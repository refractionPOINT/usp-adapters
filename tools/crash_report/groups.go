package main

import (
	_ "embed"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Group is every crash in the window that is one bug: the same reason in the
// same function of ours.
type Group struct {
	Key     string
	Crashes []*Crash // newest first
	Badge   string   // "NEW", "SPIKED (was N)" or empty
	Known   *KnownBug
	// IsRegression is set when a release that carries the fix of Known
	// still crashed.
	IsRegression bool
}

func (g *Group) latest() *Crash { return g.Crashes[0] }

// Title names the bug on one line.
func (g *Group) Title() string {
	c := g.latest()
	title := c.Reason
	if len(title) > 120 {
		title = title[:120] + "…"
	}
	// The reason is the crashed program's text: it must not be able to
	// open a code span in ours.
	title = strings.ReplaceAll(title, "`", "'")
	if title == "" {
		title = "(no reason in the report)"
	}
	if fn := c.groupFunc(); fn != "" {
		title += " in `" + Frame{Func: fn}.ShortFunc() + "`"
	}
	return title
}

// Adapters is the number of distinct adapters that crashed: one per
// organization, installation key and host.
func (g *Group) Adapters() int {
	return len(tally(g.Crashes, func(c *Crash) string { return c.Oid + "\x00" + c.SeedKey + "\x00" + c.Hostname }))
}

func (g *Group) Orgs() int {
	return len(tally(g.Crashes, func(c *Crash) string { return c.Oid }))
}

type count struct {
	Value string
	N     int
}

// tally counts the crashes by a field, most frequent first.
func tally(crashes []*Crash, field func(*Crash) string) []count {
	byValue := map[string]int{}
	for _, c := range crashes {
		byValue[field(c)]++
	}
	counts := make([]count, 0, len(byValue))
	for v, n := range byValue {
		counts = append(counts, count{v, n})
	}
	sort.Slice(counts, func(i, j int) bool {
		if counts[i].N != counts[j].N {
			return counts[i].N > counts[j].N
		}
		return counts[i].Value < counts[j].Value
	})
	return counts
}

// groupCrashes sorts the crashes into groups, the largest first.
func groupCrashes(crashes []*Crash) []*Group {
	byKey := map[string]*Group{}
	groups := []*Group{}
	sort.SliceStable(crashes, func(i, j int) bool { return crashes[i].Time.After(crashes[j].Time) })
	for _, c := range crashes {
		key := c.groupKey()
		g := byKey[key]
		if g == nil {
			g = &Group{Key: key}
			byKey[key] = g
			groups = append(groups, g)
		}
		g.Crashes = append(g.Crashes, c)
	}
	sort.SliceStable(groups, func(i, j int) bool {
		if len(groups[i].Crashes) != len(groups[j].Crashes) {
			return len(groups[i].Crashes) > len(groups[j].Crashes)
		}
		return groups[i].Key < groups[j].Key
	})
	return groups
}

// State is what one run leaves for the next to compare against.
type State struct {
	Version     int                   `json:"version"`
	Generated   time.Time             `json:"generated"`
	ReadUntil   time.Time             `json:"read_until"`
	WindowHours float64               `json:"window_hours"`
	Groups      map[string]StateGroup `json:"groups"`
}

type StateGroup struct {
	Count int    `json:"count"`
	Title string `json:"title"`
}

// loadState reads the previous run's state. A missing file is a first run
// and yields nil.
func loadState(path string) (*State, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	s := &State{}
	if err := json.Unmarshal(data, s); err != nil {
		return nil, err
	}
	return s, nil
}

func saveState(path string, groups []*Group, now time.Time, windowHours float64) error {
	s := State{Version: 1, Generated: now.UTC(), ReadUntil: now.UTC(), WindowHours: windowHours, Groups: map[string]StateGroup{}}
	for _, g := range groups {
		s.Groups[g.Key] = StateGroup{Count: len(g.Crashes), Title: g.Title()}
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// A group spiked when it crashes at least twice as often as in the previous
// run, and by enough that it is not one more crash of a rare bug.
const (
	spikeFactor   = 2.0
	spikeMinExtra = 3
)

// badge compares the groups with the previous run. With no previous run
// nothing is badged: every group would be new for no reason.
func badge(groups []*Group, prev *State, windowHours float64) {
	if prev == nil {
		return
	}
	prevHours := prev.WindowHours
	if prevHours <= 0 {
		prevHours = windowHours
	}
	for _, g := range groups {
		was, isKnown := prev.Groups[g.Key]
		switch {
		case !isKnown:
			g.Badge = "NEW"
		case float64(len(g.Crashes))/windowHours >= spikeFactor*float64(was.Count)/prevHours &&
			len(g.Crashes) >= was.Count+spikeMinExtra:
			g.Badge = "SPIKED (was " + strconv.Itoa(was.Count) + ")"
		}
	}
}

// KnownBug is a crash we already know about, matched by where it happens.
type KnownBug struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	// Frame is a substring of the function the crash is grouped under.
	Frame string `json:"frame"`
	// Reason, when set, must also be a substring of the crash reason.
	Reason string `json:"reason,omitempty"`
	// FixedIn is the first release with the fix, empty while there is none.
	FixedIn string `json:"fixed_in,omitempty"`
	// URL of a public issue or pull request.
	URL string `json:"url,omitempty"`
}

//go:embed known_bugs.json
var knownBugsJSON []byte

func loadKnownBugs(data []byte) ([]KnownBug, error) {
	bugs := []KnownBug{}
	if err := json.Unmarshal(data, &bugs); err != nil {
		return nil, err
	}
	return bugs, nil
}

// matchKnownBugs attaches the first known bug that fits each group. A crash
// of a release at or after the fix makes the group a regression.
func matchKnownBugs(groups []*Group, bugs []KnownBug) {
	for _, g := range groups {
		c := g.latest()
		for i := range bugs {
			b := &bugs[i]
			if b.Frame == "" || !strings.Contains(c.groupFunc(), b.Frame) || !strings.Contains(c.Reason, b.Reason) {
				continue
			}
			g.Known = b
			for _, crash := range g.Crashes {
				if b.FixedIn != "" && versionAtLeast(crash.Version, b.FixedIn) {
					g.IsRegression = true
				}
			}
			break
		}
	}
}

// versionAtLeast compares two release versions ("v1.32.69" or "1.32.69").
// A version that is not a release, such as a development build, is never at
// least a release: a regression is only claimed for a build known to carry
// the fix.
func versionAtLeast(version string, min string) bool {
	a, okA := parseVersion(version)
	b, okB := parseVersion(min)
	if !okA || !okB {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return true
}

func parseVersion(v string) ([3]int, bool) {
	out := [3]int{}
	parts := strings.Split(strings.TrimPrefix(strings.TrimSpace(v), "v"), ".")
	if len(parts) != 3 {
		return out, false
	}
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return out, false
		}
		out[i] = n
	}
	return out, true
}
