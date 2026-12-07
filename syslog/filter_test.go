package usp_syslog

// Tests for the syslog adapter's filtering (allowed_sources, denied_sources,
// drop_patterns). Linux routes all of 127.0.0.0/8 to loopback, so a test can
// play several distinct senders by binding its client socket to 127.0.0.2,
// 127.0.0.3, ... while the adapter listens on 127.0.0.1.

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const (
	senderAllowed   = "127.0.0.2"
	senderDenied    = "127.0.0.3"
	senderAllowedV4 = "127.0.0.4"
)

func dialTCPFrom(t *testing.T, src, addr string) net.Conn {
	t.Helper()
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(src)}, Timeout: eventuallyTimeout}
	conn, err := d.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func dialUDPFrom(t *testing.T, src, addr string) net.Conn {
	t.Helper()
	d := net.Dialer{LocalAddr: &net.UDPAddr{IP: net.ParseIP(src)}}
	conn, err := d.Dial("udp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

// requireClosedByPeer asserts the adapter closed this connection without
// reading from it: the client sees EOF or a reset, never a timeout.
func requireClosedByPeer(t *testing.T, conn net.Conn) {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(eventuallyTimeout)))
	_, err := conn.Read(make([]byte, 1))
	require.Error(t, err)
	var ne net.Error
	if errors.As(err, &ne) {
		require.False(t, ne.Timeout(), "the adapter must close a refused connection, not leave it open")
	}
}

type dropCounts struct {
	connections, datagrams, lines uint64
	bySender                      map[string]uint64
}

func (a *SyslogAdapter) dropCounts() dropCounts {
	a.drops.mu.Lock()
	defer a.drops.mu.Unlock()
	c := dropCounts{
		connections: a.drops.connections,
		datagrams:   a.drops.datagrams,
		lines:       a.drops.lines,
		bySender:    map[string]uint64{},
	}
	for k, v := range a.drops.bySender {
		c.bySender[k.String()] = v
	}
	return c
}

func syslogLine(host, msg string) string {
	return fmt.Sprintf("<13>Jun 11 09:00:00 %s app[1]: %s", host, msg)
}

// --- configuration ----------------------------------------------------------------

func TestFilterConfigParsesSources(t *testing.T) {
	t.Parallel()
	f, err := newSyslogFilter(&SyslogConfig{
		AllowedSources: []string{
			"192.0.2.10",
			" 198.51.100.0/24 ",
			"203.0.113.77/24", // host bits are masked off
			"2001:db8::/32",
			"2001:db8:ffff::1",
			"::ffff:192.0.2.20",       // IPv4-mapped forms are stored as IPv4
			"::ffff:198.51.100.0/120", // = 198.51.100.0/24
		},
		DeniedSources: []string{"192.0.2.0/30"},
		DropPatterns:  []string{`\bnoisy\b`, `(?i)debug`},
	})
	require.NoError(t, err)
	require.NotNil(t, f)
	require.Equal(t, []netip.Prefix{
		netip.MustParsePrefix("192.0.2.10/32"),
		netip.MustParsePrefix("198.51.100.0/24"),
		netip.MustParsePrefix("203.0.113.0/24"),
		netip.MustParsePrefix("2001:db8::/32"),
		netip.MustParsePrefix("2001:db8:ffff::1/128"),
		netip.MustParsePrefix("192.0.2.20/32"),
		netip.MustParsePrefix("198.51.100.0/24"),
	}, f.allowed)
	require.Equal(t, []netip.Prefix{netip.MustParsePrefix("192.0.2.0/30")}, f.denied)
	require.Len(t, f.dropPatterns, 2)
}

func TestFilterConfigNoneConfigured(t *testing.T) {
	t.Parallel()
	f, err := newSyslogFilter(&SyslogConfig{AllowedSources: []string{}, DropPatterns: nil})
	require.NoError(t, err)
	require.Nil(t, f, "no filter configured must mean no filtering work at all")
	require.True(t, f.allowsSource(netip.MustParseAddr("192.0.2.1")))
	require.False(t, f.dropsLine([]byte("anything")))
}

func TestFilterConfigRejectsInvalidEntries(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		conf    SyslogConfig
		wantErr string
	}{
		{"empty allowed entry", SyslogConfig{AllowedSources: []string{"192.0.2.1", "  "}}, "allowed_sources[1]: empty entry"},
		{"host name", SyslogConfig{AllowedSources: []string{"fw1.example.com"}}, "host names are not supported"},
		{"bad cidr", SyslogConfig{DeniedSources: []string{"192.0.2.0/33"}}, "denied_sources[0]"},
		{"garbage cidr", SyslogConfig{DeniedSources: []string{"not-an-ip/24"}}, "denied_sources[0]"},
		{"mapped prefix shorter than 96", SyslogConfig{DeniedSources: []string{"::ffff:0:0/95"}}, "use an IPv4 CIDR range"},
		{"bad regex", SyslogConfig{DropPatterns: []string{"ok", "(unclosed"}}, "drop_patterns[1]: invalid regular expression"},
		{"empty regex", SyslogConfig{DropPatterns: []string{""}}, "drop_patterns[0]: empty pattern"},
		{"ipv6 zone", SyslogConfig{AllowedSources: []string{"fe80::1%eth0"}}, "IPv6 zones are not supported"},
		{"ipv6 zone in cidr", SyslogConfig{DeniedSources: []string{"fe80::%eth0/64"}}, "denied_sources[0]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.conf.ClientOptions = testClientOptions(t)
			tc.conf.Port = 514
			err := tc.conf.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)

			// The adapter refuses to start on the same configuration.
			tc.conf.Port = 0
			tc.conf.Interface = "127.0.0.1"
			_, _, err = newSyslogAdapter(t.Context(), tc.conf, &captureSink{})
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestFilterConfigLoadsFromYAMLAndCLI covers the two ways customers deploy the
// adapter: a YAML/JSON config (cloud-managed or file) and CLI/env parameters.
func TestFilterConfigLoadsFromYAMLAndCLI(t *testing.T) {
	t.Parallel()
	var fromYAML SyslogConfig
	require.NoError(t, yaml.Unmarshal([]byte(`
port: 514
allowed_sources:
  - 10.0.0.0/8
  - 192.0.2.5
denied_sources:
  - 10.9.9.9
drop_patterns:
  - '\bnoisy-host\.example\.com\b'
`), &fromYAML))
	require.Equal(t, filterList{"10.0.0.0/8", "192.0.2.5"}, fromYAML.AllowedSources)
	require.Equal(t, filterList{"10.9.9.9"}, fromYAML.DeniedSources)
	require.Equal(t, filterList{`\bnoisy-host\.example\.com\b`}, fromYAML.DropPatterns)

	var fromCLI SyslogConfig
	require.NoError(t, utils.ParseCLI("", []string{
		"port=514",
		"allowed_sources[0]=10.0.0.0/8",
		"allowed_sources[1]=192.0.2.5",
		"denied_sources[0]=10.9.9.9",
		`drop_patterns[0]=\bnoisy-host\.example\.com\b`,
	}, &fromCLI))
	require.Equal(t, fromYAML.AllowedSources, fromCLI.AllowedSources)
	require.Equal(t, fromYAML.DeniedSources, fromCLI.DeniedSources)
	require.Equal(t, fromYAML.DropPatterns, fromCLI.DropPatterns)

	// A pattern that looks like a number or a boolean stays a string on the CLI.
	var numeric SyslogConfig
	require.NoError(t, utils.ParseCLI("", []string{"drop_patterns[0]=404", "drop_patterns[1]=true"}, &numeric))
	require.Equal(t, filterList{"404", "true"}, numeric.DropPatterns)

	// JSON (cloud-managed records and config files).
	var fromJSON SyslogConfig
	require.NoError(t, json.Unmarshal([]byte(`{"port":514,"allowed_sources":["10.0.0.0/8","192.0.2.5"],"denied_sources":["10.9.9.9"],"drop_patterns":["\\bnoisy-host\\.example\\.com\\b"]}`), &fromJSON))
	require.Equal(t, fromYAML.AllowedSources, fromJSON.AllowedSources)
	require.Equal(t, fromYAML.DeniedSources, fromJSON.DeniedSources)
	require.Equal(t, fromYAML.DropPatterns, fromJSON.DropPatterns)
}

// TestFilterConfigBlankYAMLEntryRejected covers a list item left blank (a
// template that rendered nothing): YAML would decode it to an empty list,
// silently turning an allow list into "accept everyone". It must be an error.
func TestFilterConfigBlankYAMLEntryRejected(t *testing.T) {
	t.Parallel()
	for _, doc := range []string{
		"allowed_sources: [null]\n",
		"allowed_sources:\n  - \n",
		"allowed_sources:\n  - 10.0.0.0/8\n  - ~\n",
		"denied_sources:\n  -\n",
		"drop_patterns: [null]\n",
		"empty: &nil null\nallowed_sources: [*nil]\n",
		"empty: &nil\nallowed_sources:\n  - 10.0.0.1\n  - *nil\n",
	} {
		var c SyslogConfig
		err := yaml.Unmarshal([]byte(doc), &c)
		require.Error(t, err, doc)
		require.Contains(t, err.Error(), "is empty", doc)
	}

	// JSON null entries are refused, also when the key repeats (the last
	// value must not inherit entries from the first).
	for _, doc := range []string{
		`{"port":514,"allowed_sources":[null]}`,
		`{"port":514,"allowed_sources":["10.0.0.1",null]}`,
		`{"allowed_sources":["10.0.0.1"],"allowed_sources":[null]}`,
	} {
		var j SyslogConfig
		require.ErrorContains(t, json.Unmarshal([]byte(doc), &j), "entry", doc)
	}
	var rep SyslogConfig
	require.NoError(t, json.Unmarshal([]byte(`{"allowed_sources":["10.0.0.1","10.0.0.2"],"allowed_sources":["10.0.0.3"]}`), &rep))
	require.Equal(t, filterList{"10.0.0.3"}, rep.AllowedSources, "a repeated key replaces the list")

	// CLI/env: a gap or a malformed index is an error, not a shorter list.
	for _, args := range [][]string{
		{"allowed_sources[1]=10.0.0.1"},
		{"allowed_sources[-1]=10.0.0.1"},
		{"allowed_sources[999999999999999999999]=10.0.0.1"},
		{"allowed_sources[0=10.0.0.1"},
	} {
		var c SyslogConfig
		require.Error(t, utils.ParseCLI("", args, &c), "%v", args)
	}
	// An empty string entry decodes and is refused by validation.
	j := SyslogConfig{ClientOptions: testClientOptions(t), Port: 514, AllowedSources: filterList{""}}
	require.ErrorContains(t, j.Validate(), "allowed_sources[0]: empty entry")

	// A missing key, a null value or an empty list mean "not set".
	for _, doc := range []string{"port: 514\n", "allowed_sources:\n", "allowed_sources: []\n"} {
		var c SyslogConfig
		require.NoError(t, yaml.Unmarshal([]byte(doc), &c), doc)
		f, err := newSyslogFilter(&c)
		require.NoError(t, err)
		require.Nil(t, f, doc)
	}
}

func TestDropPatternsIgnoreTrailingLineEnd(t *testing.T) {
	t.Parallel()
	f, err := newSyslogFilter(&SyslogConfig{DropPatterns: []string{`noise$`}})
	require.NoError(t, err)
	for _, l := range []string{"<13>x noise", "<13>x noise\n", "<13>x noise\r\n", "<13>x noise\r"} {
		require.True(t, f.dropsLine([]byte(l)), "%q", l)
	}
	require.False(t, f.dropsLine([]byte("<13>x noise and more\n")))
}

// --- source matching ----------------------------------------------------------------

func TestFilterAllowsSourceSemantics(t *testing.T) {
	t.Parallel()
	mk := func(allowed, denied []string) *syslogFilter {
		f, err := newSyslogFilter(&SyslogConfig{AllowedSources: allowed, DeniedSources: denied})
		require.NoError(t, err)
		return f
	}
	addr := netip.MustParseAddr

	onlyAllow := mk([]string{"10.0.0.0/8", "2001:db8::/32"}, nil)
	require.True(t, onlyAllow.allowsSource(addr("10.1.2.3")))
	require.True(t, onlyAllow.allowsSource(addr("2001:db8::5")))
	require.False(t, onlyAllow.allowsSource(addr("192.0.2.1")))
	require.False(t, onlyAllow.allowsSource(addr("2001:db9::5")))
	require.False(t, onlyAllow.allowsSource(netip.Addr{}), "an unknown sender is not on an allow list")

	onlyDeny := mk(nil, []string{"10.0.0.5"})
	require.False(t, onlyDeny.allowsSource(addr("10.0.0.5")))
	require.True(t, onlyDeny.allowsSource(addr("10.0.0.6")))
	require.True(t, onlyDeny.allowsSource(netip.Addr{}), "an unknown sender is not on a deny list")

	both := mk([]string{"10.0.0.0/8"}, []string{"10.0.0.0/24"})
	require.True(t, both.allowsSource(addr("10.0.1.1")))
	require.False(t, both.allowsSource(addr("10.0.0.1")), "deny wins over allow")
	require.False(t, both.allowsSource(addr("192.0.2.1")))

	// An IPv4 rule matches the IPv4-mapped form a dual-stack socket reports.
	require.True(t, onlyAllow.allowsSource(normalizeSender(addr("::ffff:10.1.2.3"))))
	require.False(t, onlyDeny.allowsSource(normalizeSender(addr("::ffff:10.0.0.5"))))
}

// --- TCP ------------------------------------------------------------------------------

func TestTCPAllowedSourcesRefusesOtherSenders(t *testing.T) {
	t.Parallel()
	sink := &captureSink{}
	a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
		c.AllowedSources = []string{senderAllowed}
	})

	denied := dialTCPFrom(t, senderDenied, addr)
	_, _ = denied.Write([]byte(syslogLine("fw2.example.com", "must never ship") + "\n"))
	requireClosedByPeer(t, denied)

	allowed := dialTCPFrom(t, senderAllowed, addr)
	want := []string{
		syslogLine("fw1.example.com", "first"),
		syslogLine("fw1.example.com", "second"),
	}
	_, err := allowed.Write([]byte(strings.Join(want, "\n") + "\n"))
	require.NoError(t, err)

	require.Eventually(t, func() bool { return sink.count() == 2 }, eventuallyTimeout, eventuallyTick)
	require.Equal(t, want, sink.textPayloads())
	require.Eventually(t, func() bool { return a.dropCounts().connections == 1 }, eventuallyTimeout, eventuallyTick)
	c := a.dropCounts()
	require.Equal(t, uint64(0), c.lines)
	require.Equal(t, map[string]uint64{senderDenied: 1}, c.bySender)
}

func TestTCPDeniedSourcesWinsOverAllowed(t *testing.T) {
	t.Parallel()
	sink := &captureSink{}
	a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
		c.AllowedSources = []string{"127.0.0.0/8"}
		c.DeniedSources = []string{senderDenied + "/32"}
	})

	for i := 0; i < 3; i++ {
		denied := dialTCPFrom(t, senderDenied, addr)
		_, _ = denied.Write([]byte(syslogLine("fw2.example.com", "denied") + "\n"))
		requireClosedByPeer(t, denied)
	}

	allowed := dialTCPFrom(t, senderAllowed, addr)
	line := syslogLine("fw1.example.com", "kept")
	_, err := allowed.Write([]byte(line + "\n"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return sink.count() == 1 }, eventuallyTimeout, eventuallyTick)
	require.Equal(t, []string{line}, sink.textPayloads())
	require.Eventually(t, func() bool { return a.dropCounts().connections == 3 }, eventuallyTimeout, eventuallyTick)
	require.Equal(t, map[string]uint64{senderDenied: 3}, a.dropCounts().bySender)
}

// TestTLSRefusedSenderGetsNoHandshake checks a refused sender is closed before
// the TLS handshake: it never completes one, it is not reported as a TLS
// failure (it is a configured drop, not a misconfigured client), and an
// allowed sender on the same listener works.
func TestTLSRefusedSenderGetsNoHandshake(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	server := newTestCert(t, "host1.example.com", false, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, nil)
	sink := &captureSink{}
	rec := &warningRecorder{}
	a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
		c.SslCertPath = writeTempFile(t, dir, "server.crt", server.certPEM)
		c.SslKeyPath = writeTempFile(t, dir, "server.key", server.keyPEM)
		c.DeniedSources = []string{senderDenied}
		c.ClientOptions.OnWarning = rec.record
	})
	pool := x509.NewCertPool()
	pool.AddCert(server.cert)
	tlsConf := &tls.Config{RootCAs: pool, ServerName: "host1.example.com"}

	raw := dialTCPFrom(t, senderDenied, addr)
	refused := tls.Client(raw, tlsConf)
	require.NoError(t, refused.SetDeadline(time.Now().Add(eventuallyTimeout)))
	err := refused.Handshake()
	require.Error(t, err)
	var ne net.Error
	if errors.As(err, &ne) {
		require.False(t, ne.Timeout(), "a refused sender must be closed, not left hanging")
	}

	rawOK := dialTCPFrom(t, senderAllowed, addr)
	ok := tls.Client(rawOK, tlsConf)
	require.NoError(t, ok.Handshake())
	line := syslogLine("fw1.example.com", "over tls")
	_, err = ok.Write([]byte(line + "\n"))
	require.NoError(t, err)

	require.Eventually(t, func() bool { return sink.count() == 1 }, eventuallyTimeout, eventuallyTick)
	require.Equal(t, []string{line}, sink.textPayloads())
	require.Eventually(t, func() bool { return a.dropCounts().connections == 1 }, eventuallyTimeout, eventuallyTick)
	for _, w := range rec.snapshot() {
		require.NotContains(t, w, "tls handshake", "a refused sender is not a TLS failure")
	}
}

// --- UDP ------------------------------------------------------------------------------

func TestUDPSourceFilter(t *testing.T) {
	t.Parallel()
	sink := &captureSink{}
	a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
		c.IsUDP = true
		c.AllowedSources = []string{"127.0.0.0/24"}
		c.DeniedSources = []string{senderDenied}
	})

	denied := dialUDPFrom(t, senderDenied, addr)
	outside := dialUDPFrom(t, "127.0.1.9", addr) // not in the allow list
	allowed := dialUDPFrom(t, senderAllowed, addr)

	for i := 0; i < 5; i++ {
		_, err := denied.Write([]byte(syslogLine("fw2.example.com", fmt.Sprintf("denied %d", i))))
		require.NoError(t, err)
	}
	_, err := outside.Write([]byte(syslogLine("fw3.example.com", "outside")))
	require.NoError(t, err)
	marker := syslogLine("fw1.example.com", "allowed")
	_, err = allowed.Write([]byte(marker))
	require.NoError(t, err)

	require.Eventually(t, func() bool { return sink.count() == 1 && a.dropCounts().datagrams == 6 },
		eventuallyTimeout, eventuallyTick)
	require.Equal(t, []string{marker}, sink.textPayloads())
	c := a.dropCounts()
	require.Equal(t, uint64(6), c.datagrams)
	require.Equal(t, uint64(0), c.connections)
	require.Equal(t, map[string]uint64{senderDenied: 5, "127.0.1.9": 1}, c.bySender)
}

// --- dual stack and IPv6 ----------------------------------------------------------

// TestDualStackListenerMatchesIPv4Rules listens on all interfaces (a
// dual-stack socket where the host has IPv6, on which IPv4 senders show up as
// ::ffff:a.b.c.d) and checks IPv4 rules, in either spelling, match IPv4
// senders. IPv6 senders are covered by TestSenderAddrNormalization, without
// sockets: CI containers have no IPv6 loopback.
func TestDualStackListenerMatchesIPv4Rules(t *testing.T) {
	t.Parallel()
	for _, udp := range []bool{false, true} {
		t.Run(fmt.Sprintf("udp=%v", udp), func(t *testing.T) {
			t.Parallel()
			sink := &captureSink{}
			a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
				c.Interface = "" // all interfaces, dual stack
				c.IsUDP = udp
				c.AllowedSources = []string{senderAllowed, senderAllowedV4}
				c.DeniedSources = []string{"::ffff:" + senderAllowed} // same host, mapped form: denies it
			})
			_, port, err := net.SplitHostPort(addr)
			require.NoError(t, err)
			v4 := net.JoinHostPort("127.0.0.1", port)

			send := func(src, dst, line string) {
				if udp {
					c := dialUDPFrom(t, src, dst)
					_, err := c.Write([]byte(line))
					require.NoError(t, err)
					return
				}
				c := dialTCPFrom(t, src, dst)
				_, _ = c.Write([]byte(line + "\n"))
			}

			// 127.0.0.2 is allowed and then denied by its mapped form: dropped.
			send(senderAllowed, v4, syslogLine("fw1.example.com", "v4 denied by mapped rule"))
			// 127.0.0.3 is not allowed: dropped.
			send(senderDenied, v4, syslogLine("fw2.example.com", "v4 not allowed"))
			// 127.0.0.4 is allowed: it ships.
			line4 := syslogLine("fw4.example.com", "v4 allowed")
			send(senderAllowedV4, v4, line4)

			require.Eventually(t, func() bool { return sink.count() == 1 }, eventuallyTimeout, eventuallyTick)
			require.Equal(t, []string{line4}, sink.textPayloads())
			require.Eventually(t, func() bool {
				c := a.dropCounts()
				return c.bySender[senderAllowed] == 1 && c.bySender[senderDenied] == 1
			}, eventuallyTimeout, eventuallyTick, "senders must be reported as plain IPv4: %v", a.dropCounts().bySender)
			require.Equal(t, uint64(0), a.dropCounts().bySender[senderAllowedV4], "the allowed IPv4 sender is never dropped")
		})
	}
}

// TestSenderAddrNormalization covers how a connection's peer address becomes
// the sender the rules see: IPv6 kept as is, IPv4-mapped turned into IPv4,
// zones removed, and non-IP addresses unknown.
func TestSenderAddrNormalization(t *testing.T) {
	t.Parallel()
	f, err := newSyslogFilter(&SyslogConfig{
		AllowedSources: []string{"2001:db8::/32", "10.0.0.0/8"},
		DeniedSources:  []string{"2001:db8::bad"},
	})
	require.NoError(t, err)
	cases := []struct {
		addr    net.Addr
		want    string
		allowed bool
	}{
		{&net.TCPAddr{IP: net.ParseIP("2001:db8::5"), Port: 1}, "2001:db8::5", true},
		{&net.UDPAddr{IP: net.ParseIP("2001:db8::bad"), Port: 1}, "2001:db8::bad", false},
		{&net.UDPAddr{IP: net.ParseIP("2001:db9::5"), Port: 1}, "2001:db9::5", false},
		{&net.TCPAddr{IP: net.ParseIP("fe80::1"), Port: 1, Zone: "eth0"}, "fe80::1", false},
		{&net.TCPAddr{IP: net.ParseIP("::ffff:10.1.2.3"), Port: 1}, "10.1.2.3", true},
		{&net.UDPAddr{IP: net.IPv4(10, 1, 2, 3).To16(), Port: 1}, "10.1.2.3", true},
		{&net.UnixAddr{Name: "/tmp/x", Net: "unix"}, "invalid IP", false},
	}
	for _, tc := range cases {
		got := senderAddr(tc.addr)
		require.Equal(t, tc.want, got.String(), "%v", tc.addr)
		require.Equal(t, tc.allowed, f.allowsSource(got), "%v", tc.addr)
	}
}

// --- drop_patterns ------------------------------------------------------------------

func TestDropPatternsTCPAndUDP(t *testing.T) {
	t.Parallel()
	for _, udp := range []bool{false, true} {
		t.Run(fmt.Sprintf("udp=%v", udp), func(t *testing.T) {
			t.Parallel()
			sink := &captureSink{}
			a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
				c.IsUDP = udp
				// A relay forwards several devices; drop two of them by the
				// host name in the syslog header, and one noisy program.
				c.DropPatterns = []string{
					`^<\d+>\w{3} [ \d]\d \d\d:\d\d:\d\d (switch\d+|printer)\.example\.com `,
					`\bCRON\[\d+\]:`,
				}
			})
			lines := []struct {
				text string
				keep bool
			}{
				{"<13>Jun 11 09:00:00 fw1.example.com app[1]: kept 1", true},
				{"<13>Jun 11 09:00:01 switch12.example.com lldp[3]: dropped by host", false},
				{"<13>Jun 11 09:00:02 printer.example.com spool[4]: dropped by host", false},
				{"<13>Jun 11 09:00:03 fw1.example.com CRON[99]: (root) CMD (job)", false},
				{"<13>Jun 11 09:00:04 fw1.example.com app[1]: mentions switch12.example.com but kept", true},
				{"<13>Jun 11 09:00:05 fw1.example.com app[1]: kept 2", true},
			}
			var want []string
			if udp {
				c := dialUDPFrom(t, "127.0.0.1", addr)
				for _, l := range lines {
					_, err := c.Write([]byte(l.text))
					require.NoError(t, err)
				}
			} else {
				c := dialTCPFrom(t, "127.0.0.1", addr)
				var b strings.Builder
				for _, l := range lines {
					b.WriteString(l.text + "\n")
				}
				_, err := c.Write([]byte(b.String()))
				require.NoError(t, err)
			}
			for _, l := range lines {
				if l.keep {
					want = append(want, l.text)
				}
			}

			require.Eventually(t, func() bool { return sink.count() == len(want) }, eventuallyTimeout, eventuallyTick)
			require.Equal(t, want, sink.textPayloads())
			// The last line is kept, so every line has been handled by now.
			c := a.dropCounts()
			require.Equal(t, uint64(3), c.lines)
			require.Equal(t, uint64(0), c.connections)
			require.Equal(t, uint64(0), c.datagrams)
			require.Equal(t, map[string]uint64{"127.0.0.1": 3}, c.bySender)
		})
	}
}

// TestSourceAndPatternFiltersCombine checks both kinds of filter apply
// together: an allowed sender's lines still go through drop_patterns.
func TestSourceAndPatternFiltersCombine(t *testing.T) {
	t.Parallel()
	sink := &captureSink{}
	a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
		c.AllowedSources = []string{senderAllowed}
		c.DropPatterns = []string{`debug`}
	})
	denied := dialTCPFrom(t, senderDenied, addr)
	requireClosedByPeer(t, denied)

	allowed := dialTCPFrom(t, senderAllowed, addr)
	keep := syslogLine("fw1.example.com", "info message")
	_, err := allowed.Write([]byte(syslogLine("fw1.example.com", "debug message") + "\n" + keep + "\n"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return sink.count() == 1 }, eventuallyTimeout, eventuallyTick)
	require.Equal(t, []string{keep}, sink.textPayloads())
	require.Eventually(t, func() bool {
		c := a.dropCounts()
		return c.connections == 1 && c.lines == 1
	}, eventuallyTimeout, eventuallyTick)
	require.Equal(t, map[string]uint64{senderAllowed: 1, senderDenied: 1}, a.dropCounts().bySender)
}

// --- drop reports -------------------------------------------------------------------

func TestDropReportFormatAndReset(t *testing.T) {
	t.Parallel()
	t0 := time.Now()
	s := dropStats{since: t0}
	require.Equal(t, "", s.takeReport(t0), "nothing dropped, nothing to report")

	// 12 senders with distinct counts; the report names the top 10.
	for i := 1; i <= 12; i++ {
		a := netip.AddrFrom4([4]byte{192, 0, 2, byte(i)})
		for j := 0; j < i; j++ {
			s.add(dropLine, a)
		}
	}
	s.add(dropConnection, netip.MustParseAddr("192.0.2.12"))
	s.add(dropDatagram, netip.Addr{})

	got := s.takeReport(t0.Add(5 * time.Minute))
	require.Equal(t, "syslog filter dropped 1 connections, 1 datagrams and 78 lines in the last 5m0s (top senders: "+
		"192.0.2.12=13, 192.0.2.11=11, 192.0.2.10=10, 192.0.2.9=9, 192.0.2.8=8, 192.0.2.7=7, 192.0.2.6=6, "+
		"192.0.2.5=5, 192.0.2.4=4, 192.0.2.3=3, 3 more senders=4)", got)
	require.Contains(t, got, "(top senders: 192.0.2.12=13, ")
	require.Equal(t, "", s.takeReport(t0.Add(6*time.Minute)), "counters reset after a report")
}

func TestDropReportBoundsTrackedSenders(t *testing.T) {
	t.Parallel()
	var s dropStats
	// More distinct senders than are tracked: the extra drops are counted,
	// and memory stays bounded.
	n := maxTrackedSenders + 50
	for i := 0; i < n; i++ {
		s.add(dropDatagram, netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}))
	}
	// A tracked sender keeps counting after the limit is reached.
	s.add(dropDatagram, netip.AddrFrom4([4]byte{10, 0, 0, 0}))
	s.mu.Lock()
	require.Len(t, s.bySender, maxTrackedSenders)
	require.Equal(t, uint64(50), s.otherSender)
	s.mu.Unlock()

	got := s.takeReport(time.Now())
	require.True(t, strings.HasPrefix(got, fmt.Sprintf("syslog filter dropped 0 connections, %d datagrams and 0 lines", n+1)), got)
	require.Contains(t, got, "10.0.0.0=2, ")
	require.Contains(t, got, fmt.Sprintf("%d more senders=%d", maxTrackedSenders-maxReportedSenders, maxTrackedSenders-maxReportedSenders))
	require.True(t, strings.HasSuffix(got, ", drops from untracked senders=50)"), got)
}

// TestDropReportLoggedOnClose checks the last report is logged when the
// adapter stops, so drops since the last periodic report are not lost.
func TestDropReportLoggedOnClose(t *testing.T) {
	t.Parallel()
	sink := &captureSink{}
	rec := &warningRecorder{}
	a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
		c.DeniedSources = []string{senderDenied}
		c.ClientOptions.OnWarning = rec.record
	})
	requireClosedByPeer(t, dialTCPFrom(t, senderDenied, addr))
	require.Eventually(t, func() bool { return a.dropCounts().connections == 1 }, eventuallyTimeout, eventuallyTick)

	require.NoError(t, a.Close())
	// A second Close (the test cleanup does one too) returns the listener's
	// "already closed" error as before, and must not block, panic or log a
	// second report.
	_ = a.Close()
	var reports []string
	for _, w := range rec.snapshot() {
		if strings.HasPrefix(w, "syslog filter dropped") {
			reports = append(reports, w)
		}
	}
	require.Len(t, reports, 1)
	require.Contains(t, reports[0], "dropped 1 connections, 0 datagrams and 0 lines")
	require.Contains(t, reports[0], "top senders: "+senderDenied+"=1)")
}

// TestDropReportPeriodic shortens the report interval (so it is not parallel:
// it changes a package variable read when the adapter starts) and checks a
// report is logged per interval with drops, and none for an interval without.
func TestDropReportPeriodic(t *testing.T) {
	prev := dropReportInterval
	t.Cleanup(func() { dropReportInterval = prev })
	dropReportInterval = 100 * time.Millisecond
	sink := &captureSink{}
	rec := &warningRecorder{}
	a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
		c.IsUDP = true
		c.DeniedSources = []string{senderDenied}
		c.ClientOptions.OnWarning = rec.record
	})
	dropReportInterval = prev

	reports := func() []string {
		var out []string
		for _, w := range rec.snapshot() {
			if strings.HasPrefix(w, "syslog filter dropped") {
				out = append(out, w)
			}
		}
		return out
	}

	denied := dialUDPFrom(t, senderDenied, addr)
	_, err := denied.Write([]byte("<13>dropped"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(reports()) == 1 }, eventuallyTimeout, eventuallyTick)
	require.Contains(t, reports()[0], "0 connections, 1 datagrams and 0 lines")

	// No drops: several intervals pass with no new report.
	require.Never(t, func() bool { return len(reports()) > 1 }, 350*time.Millisecond, 20*time.Millisecond)

	_, err = denied.Write([]byte("<13>dropped again"))
	require.NoError(t, err)
	_, err = denied.Write([]byte("<13>and again"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(reports()) >= 2 }, eventuallyTimeout, eventuallyTick)
	// Both datagrams may land in one interval or be split over two.
	require.Eventually(t, func() bool {
		total := 0
		for _, r := range reports()[1:] {
			var c, d, l int
			if _, err := fmt.Sscanf(r, "syslog filter dropped %d connections, %d datagrams and %d lines", &c, &d, &l); err != nil {
				return false
			}
			total += d
		}
		return total == 2
	}, eventuallyTimeout, eventuallyTick)
	require.Equal(t, uint64(0), a.dropCounts().datagrams, "reported drops are reset")
}

// TestNoFilterNoReporter checks an adapter without filtering configured starts
// no reporter and ships everything, from any sender.
func TestNoFilterNoReporter(t *testing.T) {
	t.Parallel()
	sink := &captureSink{}
	a, _, addr := startSyslogAdapter(t, sink, nil)
	require.Nil(t, a.filter)
	require.Nil(t, a.stopReport)
	line := syslogLine("fw2.example.com", "any sender ships")
	c := dialTCPFrom(t, senderDenied, addr)
	_, err := c.Write([]byte(line + "\n"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return sink.count() == 1 }, eventuallyTimeout, eventuallyTick)
	require.Equal(t, []string{line}, sink.textPayloads())
}

// TestUDPLargeDatagramFullyMatched sends a datagram larger than the 16KiB
// TCP read buffer: it ships whole, and a pattern matching past 16KiB drops it.
func TestUDPLargeDatagramFullyMatched(t *testing.T) {
	t.Parallel()
	sink := &captureSink{}
	a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
		c.IsUDP = true
		c.DropPatterns = []string{`DROPME$`}
	})
	conn, err := net.Dial("udp", addr)
	require.NoError(t, err)
	defer conn.Close()

	body := strings.Repeat("A", 40*1024)
	dropped := "<13>Jun 11 09:00:00 fw1.example.com app[1]: " + body + " DROPME\n"
	kept := "<13>Jun 11 09:00:01 fw1.example.com app[1]: " + body + " KEEP"
	_, err = conn.Write([]byte(dropped))
	require.NoError(t, err)
	_, err = conn.Write([]byte(kept))
	require.NoError(t, err)

	require.Eventually(t, func() bool { return sink.count() == 1 && a.dropCounts().lines == 1 },
		eventuallyTimeout, eventuallyTick)
	require.Equal(t, []string{kept}, sink.textPayloads(), "a large datagram ships whole")
}

// TestDropReportWithoutWarningCallback checks an embedder that sets no
// OnWarning callback does not crash when a drop report is due.
func TestDropReportWithoutWarningCallback(t *testing.T) {
	t.Parallel()
	sink := &captureSink{}
	a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
		c.DropPatterns = []string{`drop`}
		c.ClientOptions.OnWarning = nil
	})
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("<13>drop me\n<13>keep me\n"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return sink.count() == 1 && a.dropCounts().lines == 1 },
		eventuallyTimeout, eventuallyTick)
	require.NotPanics(t, func() { _ = a.Close() })
}

// TestCloseFromWarningCallback checks a warning callback that closes the
// adapter (from a periodic or the final drop report) does not deadlock.
func TestCloseFromWarningCallback(t *testing.T) {
	prev := dropReportInterval
	t.Cleanup(func() { dropReportInterval = prev })

	for _, periodic := range []bool{true, false} {
		t.Run(fmt.Sprintf("periodic=%v", periodic), func(t *testing.T) {
			dropReportInterval = 50 * time.Millisecond
			if !periodic {
				dropReportInterval = time.Hour // only the final report fires
			}
			sink := &captureSink{}
			var self atomic.Pointer[SyslogAdapter]
			closed := make(chan error, 2)
			a, _, addr := startSyslogAdapter(t, sink, func(c *SyslogConfig) {
				c.IsUDP = true
				c.DropPatterns = []string{`drop`}
				c.ClientOptions.OnWarning = func(msg string) {
					if strings.HasPrefix(msg, "syslog filter dropped") {
						closed <- self.Load().Close()
					}
				}
			})
			self.Store(a)
			conn, err := net.Dial("udp", addr)
			require.NoError(t, err)
			defer conn.Close()
			_, err = conn.Write([]byte("<13>drop me"))
			require.NoError(t, err)
			if !periodic {
				// No periodic report resets the counter in this case.
				require.Eventually(t, func() bool { return a.dropCounts().lines == 1 }, eventuallyTimeout, eventuallyTick)
			}
			// In the periodic case, the report reaching the callback (which
			// then closes the adapter) is itself the proof of the drop.

			done := make(chan struct{})
			go func() {
				if !periodic {
					_ = a.Close()
				}
				<-closed
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(eventuallyTimeout):
				t.Fatal("Close from the warning callback deadlocked")
			}
		})
	}
}
