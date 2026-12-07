package usp_syslog

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

// Filtering lets the operator decide, in the adapter's configuration, which
// syslog data is never sent to LimaCharlie. Adapter data is metered on what
// LimaCharlie receives, so dropping here (before shipping) is the only place
// a filter reduces ingestion.
//
//   - allowed_sources: when set, only these senders (IPs or CIDR ranges) are
//     accepted. Everything else is dropped.
//   - denied_sources: senders (IPs or CIDR ranges) that are always dropped,
//     even when they also match allowed_sources.
//   - drop_patterns: regular expressions (RE2 syntax) matched against each raw
//     syslog line, without its trailing CR/LF; a line matching any of them is
//     dropped. This covers senders that reach the adapter through a relay,
//     where the sender address is the relay's and the original host only
//     appears in the syslog header.
//
// An empty list is the same as not setting the option. These options reduce
// ingestion; they are not a security boundary (UDP senders can be spoofed).
//
// A TCP or TLS connection from a dropped sender is closed as soon as it is
// accepted, before any TLS handshake or read. A UDP datagram from a dropped
// sender is discarded on receipt.

// dropReportInterval is how often the adapter logs what it dropped. A variable
// only so tests can shorten it.
var dropReportInterval = 5 * time.Minute

const (
	// maxTrackedSenders bounds the per-sender drop counters kept between two
	// reports, so a flood of spoofed UDP source addresses cannot grow memory
	// without limit. Drops from senders beyond it are counted as "other".
	maxTrackedSenders = 1024
	// maxReportedSenders is how many of the top senders a report names.
	maxReportedSenders = 10
)

// filterList is a list of filter entries that refuses null entries, in YAML
// (including aliases to null and blank "- " items) and in JSON (which the
// CLI/env parser also goes through). Decoded into a plain []string, a null
// entry silently disappears or becomes "", and an allow list whose entries
// all disappeared would mean "accept everyone". A null or missing list is
// the same as an empty one: the option is not set.
type filterList []string

func (l *filterList) UnmarshalYAML(n *yaml.Node) error {
	var raw []*string
	if err := n.Decode(&raw); err != nil {
		return err
	}
	return l.set(raw)
}

func (l *filterList) UnmarshalJSON(b []byte) error {
	// Decode into a fresh slice: decoding into the existing one could keep
	// a previous value where the new list has a null.
	var raw []*string
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	return l.set(raw)
}

func (l *filterList) set(raw []*string) error {
	if raw == nil {
		*l = nil
		return nil
	}
	out := make(filterList, 0, len(raw))
	for i, s := range raw {
		if s == nil {
			return fmt.Errorf("entry %d is empty", i)
		}
		out = append(out, *s)
	}
	*l = out
	return nil
}

type syslogFilter struct {
	allowed      []netip.Prefix
	denied       []netip.Prefix
	dropPatterns []*regexp.Regexp
}

// newSyslogFilter builds the filter from the configuration. It returns nil
// when no filtering is configured, so the hot path costs nothing then.
func newSyslogFilter(c *SyslogConfig) (*syslogFilter, error) {
	allowed, err := parseSources("allowed_sources", c.AllowedSources)
	if err != nil {
		return nil, err
	}
	denied, err := parseSources("denied_sources", c.DeniedSources)
	if err != nil {
		return nil, err
	}
	patterns := make([]*regexp.Regexp, 0, len(c.DropPatterns))
	for i, p := range c.DropPatterns {
		if p == "" {
			return nil, fmt.Errorf("drop_patterns[%d]: empty pattern", i)
		}
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, fmt.Errorf("drop_patterns[%d]: invalid regular expression %q: %v", i, p, err)
		}
		patterns = append(patterns, re)
	}
	if len(allowed) == 0 && len(denied) == 0 && len(patterns) == 0 {
		return nil, nil
	}
	return &syslogFilter{
		allowed:      allowed,
		denied:       denied,
		dropPatterns: patterns,
	}, nil
}

// parseSources parses a list of IP addresses and CIDR ranges. IPv4-mapped
// IPv6 forms (::ffff:10.0.0.1, ::ffff:10.0.0.0/104) are normalized to IPv4,
// as sender addresses are, so either spelling matches the same senders.
func parseSources(field string, entries []string) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(entries))
	for i, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, fmt.Errorf("%s[%d]: empty entry", field, i)
		}
		var p netip.Prefix
		if strings.Contains(s, "/") {
			var err error
			if p, err = netip.ParsePrefix(s); err != nil {
				return nil, fmt.Errorf("%s[%d]: %q is not an IP address or CIDR range: %v", field, i, s, err)
			}
			if p.Addr().Zone() != "" {
				return nil, fmt.Errorf("%s[%d]: %q: IPv6 zones are not supported", field, i, s)
			}
			if p.Addr().Is4In6() {
				if p.Bits() < 96 {
					return nil, fmt.Errorf("%s[%d]: %q mixes IPv4-mapped and IPv6 addresses; use an IPv4 CIDR range", field, i, s)
				}
				p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
			}
		} else {
			a, err := netip.ParseAddr(s)
			if err != nil {
				return nil, fmt.Errorf("%s[%d]: %q is not an IP address or CIDR range (host names are not supported): %v", field, i, s, err)
			}
			if a.Zone() != "" {
				return nil, fmt.Errorf("%s[%d]: %q: IPv6 zones are not supported", field, i, s)
			}
			a = a.Unmap()
			p = netip.PrefixFrom(a, a.BitLen())
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

func prefixesContain(prefixes []netip.Prefix, a netip.Addr) bool {
	for _, p := range prefixes {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// normalizeSender returns the sender address in the form the configured
// prefixes use: IPv4-mapped addresses (seen on dual-stack listeners) as
// IPv4, and without an IPv6 zone.
func normalizeSender(a netip.Addr) netip.Addr {
	return a.Unmap().WithZone("")
}

// allowsSource reports whether data from this sender may be shipped. A sender
// whose address is unknown is only accepted when no allow list is set.
func (f *syslogFilter) allowsSource(a netip.Addr) bool {
	if f == nil {
		return true
	}
	if len(f.allowed) != 0 && !prefixesContain(f.allowed, a) {
		return false
	}
	return !prefixesContain(f.denied, a)
}

// dropsLine reports whether a line matches one of the drop patterns. The
// line is matched without its trailing CR/LF, so a pattern anchored with $
// behaves the same over TCP (where the framing LF is already stripped) and
// UDP (where senders often end the datagram with LF or CRLF).
func (f *syslogFilter) dropsLine(line []byte) bool {
	if f == nil || len(f.dropPatterns) == 0 {
		return false
	}
	line = bytes.TrimRight(line, "\r\n")
	for _, re := range f.dropPatterns {
		if re.Match(line) {
			return true
		}
	}
	return false
}

// senderAddr extracts the sender's IP from a connection's remote address.
// It returns the zero Addr when the address is not an IP address.
func senderAddr(addr net.Addr) netip.Addr {
	switch v := addr.(type) {
	case *net.TCPAddr:
		return normalizeSender(v.AddrPort().Addr())
	case *net.UDPAddr:
		return normalizeSender(v.AddrPort().Addr())
	}
	return netip.Addr{}
}

// dropStats counts what the filter dropped since the last report.
type dropStats struct {
	mu          sync.Mutex
	connections uint64 // TCP/TLS connections refused by sender
	datagrams   uint64 // UDP datagrams discarded by sender
	lines       uint64 // lines matching a drop pattern
	bySender    map[netip.Addr]uint64
	otherSender uint64    // drops from senders beyond maxTrackedSenders
	since       time.Time // start of the current reporting window
}

type dropKind int

const (
	dropConnection dropKind = iota
	dropDatagram
	dropLine
)

func (s *dropStats) add(kind dropKind, sender netip.Addr) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch kind {
	case dropConnection:
		s.connections++
	case dropDatagram:
		s.datagrams++
	case dropLine:
		s.lines++
	}
	if s.bySender == nil {
		s.bySender = make(map[netip.Addr]uint64)
	}
	if _, ok := s.bySender[sender]; ok || len(s.bySender) < maxTrackedSenders {
		s.bySender[sender]++
	} else {
		s.otherSender++
	}
}

// takeReport returns a summary of the drops since the last call and resets
// the counters. The window and the counts are taken together, so concurrent
// callers (the periodic reporter and Close) each report a consistent window.
// It returns "" when nothing was dropped.
func (s *dropStats) takeReport(now time.Time) string {
	s.mu.Lock()
	connections, datagrams, lines := s.connections, s.datagrams, s.lines
	bySender, other := s.bySender, s.otherSender
	period := now.Sub(s.since)
	s.connections, s.datagrams, s.lines = 0, 0, 0
	s.bySender, s.otherSender = nil, 0
	s.since = now
	s.mu.Unlock()

	if connections == 0 && datagrams == 0 && lines == 0 {
		return ""
	}

	type senderCount struct {
		addr  netip.Addr
		count uint64
	}
	senders := make([]senderCount, 0, len(bySender))
	for a, n := range bySender {
		senders = append(senders, senderCount{a, n})
	}
	sort.Slice(senders, func(i, j int) bool {
		if senders[i].count != senders[j].count {
			return senders[i].count > senders[j].count
		}
		return senders[i].addr.Less(senders[j].addr)
	})

	parts := []string{}
	for i, sc := range senders {
		if i == maxReportedSenders {
			break
		}
		name := "unknown"
		if sc.addr.IsValid() {
			name = sc.addr.String()
		}
		parts = append(parts, fmt.Sprintf("%s=%d", name, sc.count))
	}
	if more := len(senders) - len(parts); more > 0 {
		var n uint64
		for _, sc := range senders[len(parts):] {
			n += sc.count
		}
		parts = append(parts, fmt.Sprintf("%d more senders=%d", more, n))
	}
	if other > 0 {
		// Senders past maxTrackedSenders: their drops are counted, not named.
		parts = append(parts, fmt.Sprintf("drops from untracked senders=%d", other))
	}

	return fmt.Sprintf("syslog filter dropped %d connections, %d datagrams and %d lines in the last %s (top senders: %s)",
		connections, datagrams, lines, period.Round(time.Second), strings.Join(parts, ", "))
}
