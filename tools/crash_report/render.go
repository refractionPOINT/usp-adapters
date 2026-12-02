package main

import (
	"fmt"
	"strings"
	"time"
)

const (
	timeLayout = "2006-01-02 15:04 MST"
	// noChange is the line that says a run found nothing to look at.
	noChange = "Nothing new and nothing spiking against the previous run."
	// maxOutputLines bounds the sample of the runtime's output per group.
	maxOutputLines = 60
	maxAdapters    = 5
)

// Run is everything one report is rendered from.
type Run struct {
	Now      time.Time
	Start    time.Time
	Projects []string
	Failed   map[string]string // project -> reason
	Groups   []*Group
	// IsFirstRun: there was no previous state, so nothing is badged.
	IsFirstRun bool
}

func (r *Run) windowHours() float64 { return r.Now.Sub(r.Start).Hours() }

func (r *Run) crashes() []*Crash {
	all := []*Crash{}
	for _, g := range r.Groups {
		all = append(all, g.Crashes...)
	}
	return all
}

func render(r *Run) string {
	b := &strings.Builder{}
	all := r.crashes()
	changed, regressions, isNew, isSpiking := []int{}, 0, 0, 0
	for i, g := range r.Groups {
		if g.Badge != "" {
			changed = append(changed, i)
		}
		if g.Badge == "NEW" {
			isNew++
		} else if g.Badge != "" {
			isSpiking++
		}
		if g.IsRegression {
			regressions++
		}
	}

	fmt.Fprintf(b, "# Adapter crash report %s\n\n", r.Now.Format("2006-01-02"))
	fmt.Fprintf(b, "Generated: %s\n\n", r.Now.Format(timeLayout))
	fmt.Fprintf(b, "Window: %s to %s (%.0f h)\n\n", r.Start.In(r.Now.Location()).Format(timeLayout), r.Now.Format(timeLayout), r.windowHours())
	fmt.Fprintf(b, "Projects read: %d of %d\n\n", len(r.Projects)-len(r.Failed), len(r.Projects))
	for _, p := range r.Projects {
		if reason, isFailed := r.Failed[p]; isFailed {
			fmt.Fprintf(b, "> **Failed to read `%s`**: %s. Its crashes are missing from this report, and the state was not saved.\n\n", p, reason)
		}
	}
	if r.IsFirstRun {
		b.WriteString("> First run against this state file, so there is nothing to compare with: no crash below is flagged new. The next run is the first that can tell.\n\n")
	}

	b.WriteString("## Summary\n\n|  |  |\n| --- | --- |\n")
	fmt.Fprintf(b, "| crash reports | %d |\n", len(all))
	fmt.Fprintf(b, "| crash groups | %d |\n", len(r.Groups))
	fmt.Fprintf(b, "| adapters that crashed | %d |\n", (&Group{Crashes: all}).Adapters())
	fmt.Fprintf(b, "| organizations | %d |\n", (&Group{Crashes: all}).Orgs())
	fmt.Fprintf(b, "| **new** groups | %d |\n", isNew)
	fmt.Fprintf(b, "| **spiking** groups | %d |\n", isSpiking)
	fmt.Fprintf(b, "| a **regression** of a known issue | %d |\n\n", regressions)

	fmt.Fprintf(b, "## What changed (%d)\n\n", len(changed))
	if len(changed) == 0 {
		b.WriteString(noChange + "\n\n")
	}
	for _, i := range changed {
		g := r.Groups[i]
		// "index out of range [7]" would otherwise end the link text early.
		text := strings.NewReplacer("[", `\[`, "]", `\]`).Replace(g.Title())
		fmt.Fprintf(b, "- **%s** [%s](#g%d): %s\n", g.Badge, text, i+1, groupCounts(g))
	}
	if len(changed) > 0 {
		b.WriteString("\n")
	}

	fmt.Fprintf(b, "## Crash groups (%d)\n\n", len(r.Groups))
	if len(r.Groups) == 0 {
		b.WriteString("No crash report in the window.\n")
	}
	for i, g := range r.Groups {
		renderGroup(b, i+1, g, r.Now.Location())
	}
	return b.String()
}

func groupCounts(g *Group) string {
	return fmt.Sprintf("%s on %s in %s", plural(len(g.Crashes), "crash", "crashes"),
		plural(g.Adapters(), "adapter", "adapters"), plural(g.Orgs(), "organization", "organizations"))
}

func plural(n int, one string, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

func renderGroup(b *strings.Builder, n int, g *Group, loc *time.Location) {
	c := g.latest()
	fmt.Fprintf(b, "<a id=\"g%d\"></a>\n\n### %d. %s", n, n, g.Title())
	if g.Badge != "" {
		fmt.Fprintf(b, " **%s**", g.Badge)
	}
	if g.IsRegression {
		b.WriteString(" **REGRESSION**")
	}
	b.WriteString("\n\n")

	fmt.Fprintf(b, "- Crashes: %s\n", groupCounts(g))
	if c.Own != nil {
		fmt.Fprintf(b, "- First frame in our code: `%s` at `%s` (in %s)\n", code(c.Own.ShortFunc()), code(c.Own.Location()), orUnknown(c.Version))
	} else {
		b.WriteString("- First frame in our code: none on the faulting goroutine\n")
	}
	if c.Signal != "" {
		fmt.Fprintf(b, "- Signal: `%s`\n", code(c.Signal))
	}
	fmt.Fprintf(b, "- Versions: %s\n", tallyLine(g.Crashes, func(c *Crash) string { return orUnknown(c.Version) }))
	fmt.Fprintf(b, "- Runtime: %s\n", tallyLine(g.Crashes, func(c *Crash) string { return orUnknown(c.Runtime) }))
	fmt.Fprintf(b, "- Adapter types: %s\n", tallyLine(g.Crashes, func(c *Crash) string { return orUnknown(c.AdapterType) }))
	fmt.Fprintf(b, "- Platforms: %s\n", tallyLine(g.Crashes, func(c *Crash) string { return orUnknown(c.Platform) }))
	oldest := g.Crashes[len(g.Crashes)-1]
	fmt.Fprintf(b, "- Seen: %s to %s\n", oldest.Time.In(loc).Format(timeLayout), c.Time.In(loc).Format(timeLayout))
	if k := g.Known; k != nil {
		fmt.Fprintf(b, "- Known issue: %s", k.Title)
		if k.ID != "" {
			fmt.Fprintf(b, " (`%s`)", k.ID)
		}
		switch {
		case g.IsRegression:
			fmt.Fprintf(b, ", fixed in %s and **still crashing in a release that has the fix**", k.FixedIn)
		case k.FixedIn != "":
			fmt.Fprintf(b, ", fixed in %s; every crash here is from an older release", k.FixedIn)
		default:
			b.WriteString(", not fixed yet")
		}
		if k.URL != "" {
			fmt.Fprintf(b, " — %s", k.URL)
		}
		b.WriteString("\n")
	}
	adapters := tally(g.Crashes, func(c *Crash) string { return c.Oid + " / " + orUnknown(c.Hostname) })
	b.WriteString("- Adapters (organization / host):\n")
	for i, a := range adapters {
		if i == maxAdapters {
			fmt.Fprintf(b, "  - and %d more\n", len(adapters)-maxAdapters)
			break
		}
		fmt.Fprintf(b, "  - `%s` (%d)\n", code(a.Value), a.N)
	}

	fmt.Fprintf(b, "\nLatest report, %s", c.Time.In(loc).Format(timeLayout))
	if c.Revision != "" {
		fmt.Fprintf(b, ", revision `%s`", c.Revision)
	}
	if c.Truncated {
		b.WriteString(", cut at the size limit")
	}
	b.WriteString(":\n\n```\n")
	lines := strings.Split(strings.TrimRight(c.Output, "\n"), "\n")
	if len(lines) > maxOutputLines {
		lines = append(lines[:maxOutputLines], fmt.Sprintf("... %d more lines", len(lines)-maxOutputLines))
	}
	// A fence inside the report would end ours.
	b.WriteString(strings.ReplaceAll(strings.Join(lines, "\n"), "```", "'''"))
	b.WriteString("\n```\n\n")
}

// code makes a value from a report safe inside a code span of ours. The
// header fields need none of it: parseReport only keeps them well formed.
func code(s string) string { return oneLine(s, 200) }

func orUnknown(s string) string {
	if s == "" {
		return "unknown"
	}
	return s
}

func tallyLine(crashes []*Crash, field func(*Crash) string) string {
	parts := []string{}
	for _, c := range tally(crashes, field) {
		parts = append(parts, fmt.Sprintf("%s (%d)", c.Value, c.N))
	}
	return strings.Join(parts, ", ")
}
