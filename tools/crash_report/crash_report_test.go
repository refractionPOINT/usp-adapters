package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The crash outputs below are what Go prints, taken from real crashes of a
// program built with -trimpath like a release.

const nilDeref = `panic: runtime error: invalid memory address or nil pointer dereference
[signal SIGSEGV: segmentation violation code=0x2 addr=0x0 pc=0x100fb1cb4]

goroutine 6 [running]:
github.com/refractionPOINT/usp-adapters/falconcloud.(*FalconCloudAdapter).handleStream(...)
	github.com/refractionPOINT/usp-adapters/falconcloud/client.go:210
github.com/refractionPOINT/usp-adapters/falconcloud.(*FalconCloudAdapter).run.func1()
	github.com/refractionPOINT/usp-adapters/falconcloud/client.go:150 +0x44
created by github.com/refractionPOINT/usp-adapters/falconcloud.(*FalconCloudAdapter).run in goroutine 1
	github.com/refractionPOINT/usp-adapters/falconcloud/client.go:148 +0x114
`

const mapWrites = `fatal error: concurrent map writes

goroutine 13 [running]:
internal/runtime/maps.fatal({0x104a08da2?, 0x0?})
	runtime/panic.go:1046 +0x20
github.com/refractionPOINT/usp-adapters/o365.(*Office365Adapter).track(0xc000124000, {0xc00001a0f0, 0x24})
	github.com/refractionPOINT/usp-adapters/o365/client.go:88 +0x40
created by github.com/refractionPOINT/usp-adapters/o365.NewOffice365Adapter in goroutine 1
	github.com/refractionPOINT/usp-adapters/o365/client.go:61 +0x1a4

goroutine 1 [select (no cases)]:
main.main()
	github.com/refractionPOINT/usp-adapters/containers/general/tool.go:300 +0x204

goroutine 7 [running]:
	goroutine running on other thread; stack unavailable
created by github.com/refractionPOINT/usp-adapters/o365.NewOffice365Adapter in goroutine 1
	github.com/refractionPOINT/usp-adapters/o365/client.go:61 +0x1a4
`

const clientLibraryOnly = `panic: send on closed channel

goroutine 44 [running]:
github.com/refractionPOINT/go-uspclient.(*Client).Ship(0xc0001a2000, 0xc000490000, 0x2540be400)
	github.com/refractionPOINT/go-uspclient@v1.6.29/client.go:901 +0x1f0
created by net/http.(*Server).Serve in goroutine 20
	net/http/server.go:3454 +0x3d8
`

const deadlock = `fatal error: all goroutines are asleep - deadlock!

goroutine 1 [select (no cases)]:
main.main()
	github.com/refractionPOINT/usp-adapters/containers/general/tool.go:300 +0x180
`

func indexOutOfRange(index int, line int) string {
	return fmt.Sprintf(`panic: runtime error: index out of range [%d] with length 1

goroutine 1 [running]:
github.com/refractionPOINT/usp-adapters/syslog.(*SyslogAdapter).parse(0xc0000%d, {0xc000100000, 0x40, 0x40})
	github.com/refractionPOINT/usp-adapters/syslog/client.go:%d +0x194
main.main()
	github.com/refractionPOINT/usp-adapters/containers/general/tool.go:120 +0x88
`, index, index, line)
}

// withHeader is a report as the adapter sends it.
func withHeader(version string, adapterType string, output string) string {
	return "usp-adapter crash report\nversion: " + version + "\nrevision: 0123abc\nruntime: go1.27.4 linux/amd64\nadapter: " +
		adapterType + "\nstarted: 2026-12-01T10:00:00Z\n" + crashOutputMarker + output
}

func parsed(report string) *Crash {
	c := &Crash{}
	parseReport(c, report)
	return c
}

func TestParseReport(t *testing.T) {
	c := parsed(withHeader("v1.32.69", "falconcloud", nilDeref))
	if c.Version != "v1.32.69" || c.Revision != "0123abc" || c.Runtime != "go1.27.4 linux/amd64" || c.AdapterType != "falconcloud" || c.Started != "2026-12-01T10:00:00Z" {
		t.Fatalf("header: %+v", c)
	}
	if c.Reason != "panic: runtime error: invalid memory address or nil pointer dereference" {
		t.Fatalf("reason: %q", c.Reason)
	}
	if !strings.HasPrefix(c.Signal, "[signal SIGSEGV") {
		t.Fatalf("signal: %q", c.Signal)
	}
	if len(c.Stack) != 3 {
		t.Fatalf("stack: %+v", c.Stack)
	}
	if c.Own == nil || c.Own.ShortFunc() != "falconcloud.(*FalconCloudAdapter).handleStream" || c.Own.Location() != "falconcloud/client.go:210" {
		t.Fatalf("own frame: %+v", c.Own)
	}
	// The goroutine's creator is a frame too: it is all there is to go on
	// when the goroutine body is not ours.
	if got := c.Stack[2].Func; got != ownModule+"falconcloud.(*FalconCloudAdapter).run" {
		t.Fatalf("created by: %q", got)
	}
}

func TestParseReportShapes(t *testing.T) {
	for name, tc := range map[string]struct {
		report, reason, ownFunc, location string
	}{
		"runtime frames above ours are skipped": {withHeader("v1.32.69", "o365", mapWrites),
			"fatal error: concurrent map writes", "o365.(*Office365Adapter).track", "o365/client.go:88"},
		"the client library is ours when nothing else is": {withHeader("v1.32.69", "syslog", clientLibraryOnly),
			"panic: send on closed channel", "go-uspclient.(*Client).Ship", "go-uspclient@v1.6.29/client.go:901"},
		"no running goroutine": {withHeader("v1.32.69", "file", deadlock),
			"fatal error: all goroutines are asleep - deadlock!", "main.main", "containers/general/tool.go:300"},
		"no header": {mapWrites,
			"fatal error: concurrent map writes", "o365.(*Office365Adapter).track", "o365/client.go:88"},
		"windows line endings": {withHeader("v1.32.69", "o365", strings.ReplaceAll(mapWrites, "\n", "\r\n")),
			"fatal error: concurrent map writes", "o365.(*Office365Adapter).track", "o365/client.go:88"},
	} {
		c := parsed(tc.report)
		if c.Reason != tc.reason || c.Own == nil || c.Own.ShortFunc() != tc.ownFunc || c.Own.Location() != tc.location {
			t.Errorf("%s: reason %q, own %+v", name, c.Reason, c.Own)
		}
	}

	// Output that is not a crash we know still yields something to read.
	c := parsed(withHeader("v1.32.69", "file", "SIGQUIT: quit\nPC=0x1 m=0 sigcode=0\n"))
	if c.Reason != "SIGQUIT: quit" || c.Own != nil || c.groupFunc() != "" {
		t.Fatalf("unknown output: %+v", c)
	}
	// A report cut in the middle of a frame keeps the frames before it.
	cut := nilDeref[:strings.Index(nilDeref, "/client.go:150")]
	if c := parsed(cut); len(c.Stack) != 2 || c.Stack[1].File != "" || c.Own == nil {
		t.Fatalf("cut report: %+v", c.Stack)
	}
	if c := parsed(""); c.Reason != "" || c.Stack != nil {
		t.Fatalf("empty report: %+v", c)
	}
}

func TestGroupKey(t *testing.T) {
	a := parsed(withHeader("v1.32.69", "syslog", indexOutOfRange(7, 90)))
	// Another index, another address, and another line in a later release.
	b := parsed(withHeader("v1.32.70", "syslog", indexOutOfRange(12, 97)))
	if a.groupKey() != b.groupKey() {
		t.Fatal("one bug has two keys")
	}
	keys := map[string]bool{a.groupKey(): true}
	for _, other := range []string{nilDeref, mapWrites, clientLibraryOnly, deadlock} {
		keys[parsed(other).groupKey()] = true
	}
	if len(keys) != 5 {
		t.Fatalf("%d keys for 5 bugs", len(keys))
	}
}

func crashesOf(output string, n int) []*Crash {
	crashes := []*Crash{}
	for i := 0; i < n; i++ {
		c := parsed(withHeader("v1.32.69", "x", output))
		c.Oid, c.Hostname = "org", fmt.Sprintf("host-%d", i)
		crashes = append(crashes, c)
	}
	return crashes
}

func TestBadge(t *testing.T) {
	key := func(output string) string { return parsed(output).groupKey() }
	groups := func() []*Group {
		return groupCrashes(append(append(crashesOf(nilDeref, 8), crashesOf(mapWrites, 4)...), crashesOf(deadlock, 1)...))
	}
	badges := func(gs []*Group) string {
		out := []string{}
		for _, g := range gs {
			out = append(out, g.Badge)
		}
		return strings.Join(out, "|")
	}

	gs := groups()
	badge(gs, nil, 24)
	if got := badges(gs); got != "||" {
		t.Fatalf("first run badged: %q", got)
	}

	// nil deref: 2 -> 8 spikes. map writes: 3 -> 4 is one more crash, not a
	// spike. The deadlock was not there.
	prev := &State{WindowHours: 24, Groups: map[string]StateGroup{key(nilDeref): {Count: 2}, key(mapWrites): {Count: 3}}}
	gs = groups()
	badge(gs, prev, 24)
	if got := badges(gs); got != "SPIKED (was 2)||NEW" {
		t.Fatalf("badges: %q", got)
	}

	// The same 8 crashes over a window four times as long are not a spike.
	gs = groups()
	badge(gs, prev, 96)
	if got := badges(gs); got != "||NEW" {
		t.Fatalf("badges over a longer window: %q", got)
	}
}

func TestKnownBugs(t *testing.T) {
	bugs := []KnownBug{
		{ID: "falcon-nil", Title: "nil stream", Frame: "falconcloud.(*FalconCloudAdapter).handleStream", FixedIn: "v1.32.70"},
		{ID: "map-other", Title: "not this one", Frame: "o365.(*Office365Adapter).track", Reason: "nil pointer"},
		{ID: "map", Title: "map race", Frame: "o365.(*Office365Adapter).track", Reason: "concurrent map writes"},
	}
	old := crashesOf(nilDeref, 2)
	gs := groupCrashes(append(old, crashesOf(mapWrites, 1)...))
	matchKnownBugs(gs, bugs)
	if gs[0].Known == nil || gs[0].Known.ID != "falcon-nil" || gs[0].IsRegression {
		t.Fatalf("a crash older than the fix: %+v", gs[0])
	}
	if gs[1].Known == nil || gs[1].Known.ID != "map" || gs[1].IsRegression {
		t.Fatalf("an unfixed bug: %+v", gs[1])
	}

	old[1].Version = "v1.32.70"
	gs = groupCrashes(old)
	matchKnownBugs(gs, bugs)
	if !gs[0].IsRegression {
		t.Fatal("a crash in the release with the fix is a regression")
	}
	// A development build is not known to carry the fix.
	old[1].Version = "(devel)"
	gs = groupCrashes(old)
	matchKnownBugs(gs, bugs)
	if gs[0].IsRegression {
		t.Fatal("a development build claimed as a regression")
	}

	for _, tc := range []struct {
		version, min string
		want         bool
	}{
		{"v1.32.70", "1.32.70", true}, {"1.33.0", "v1.32.70", true}, {"v2.0.0", "v1.32.70", true},
		{"v1.32.69", "v1.32.70", false}, {"v1.9.99", "v1.32.0", false}, {"", "v1.0.0", false}, {"v1.2", "v1.0.0", false},
	} {
		if got := versionAtLeast(tc.version, tc.min); got != tc.want {
			t.Errorf("versionAtLeast(%q, %q) = %v", tc.version, tc.min, got)
		}
	}
	if _, err := loadKnownBugs(knownBugsJSON); err != nil {
		t.Fatalf("known_bugs.json: %v", err)
	}
}

// entry is a log entry as gcloud prints it.
func entry(ts time.Time, oid string, host string, report string) map[string]any {
	return map[string]any{
		"timestamp": ts.UTC().Format(time.RFC3339Nano),
		"jsonPayload": map[string]any{
			"message": "Received adapter crash report (512 bytes)",
			"lc_data": map[string]any{
				"oid": oid, "hostname": host, "platform": "json", "seed_key": "seed-" + host,
				"instance_id": "i-" + host, "report": report, "report_size": len(report), "is_truncated": false,
			},
		},
	}
}

// fakeGcloud answers `gcloud logging read` per project, and records what it
// was asked.
type fakeGcloud struct {
	entries map[string][]map[string]any
	stderr  map[string]string
	filters []string
}

func (f *fakeGcloud) run(name string, args ...string) ([]byte, []byte, error) {
	project := ""
	for _, a := range args {
		if p, ok := strings.CutPrefix(a, "--project="); ok {
			project = p
		}
	}
	f.filters = append(f.filters, args[2])
	if msg, isFailing := f.stderr[project]; isFailing {
		return nil, []byte(msg), errors.New("exit status 1")
	}
	data, _ := json.Marshal(f.entries[project])
	return data, nil, nil
}

func runTool(t *testing.T, g *fakeGcloud, now time.Time, args ...string) (code int, stdout string, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = mainWith(args, &out, &errOut, g.run, now)
	return code, out.String(), errOut.String()
}

func TestRunComparesWithThePreviousRun(t *testing.T) {
	t.Setenv(projectsEnv, "")
	dir := t.TempDir()
	now := time.Date(2026, 12, 2, 9, 0, 0, 0, time.FixedZone("EST", -5*3600))
	g := &fakeGcloud{entries: map[string][]map[string]any{
		"region-a": {
			entry(now.Add(-2*time.Hour), "org-1", "host-a", withHeader("v1.32.69", "falconcloud", nilDeref)),
			entry(now.Add(-3*time.Hour), "org-1", "host-b", withHeader("v1.32.69", "falconcloud", nilDeref)),
			// A log line of the same query with no report in it.
			{"timestamp": now.UTC().Format(time.RFC3339), "jsonPayload": map[string]any{"message": "unrelated"}},
		},
		"region-b": {
			entry(now.Add(-5*time.Hour), "org-2", "host-c", withHeader("v1.32.68", "o365", mapWrites)),
		},
	}}

	code, stdout, stderr := runTool(t, g, now, "--project", "region-a, region-b", "--out-dir", dir)
	if code != exitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	path := filepath.Join(dir, "2026-12-02.md")
	if stdout != "wrote "+path+"\n" {
		t.Fatalf("stdout: %q", stdout)
	}
	report := readFile(t, path)
	if latest := readFile(t, filepath.Join(dir, "latest.md")); latest != report {
		t.Fatal("latest.md is not the report")
	}
	for _, want := range []string{
		"Generated: 2026-12-02 09:00 EST",
		"Window: 2026-12-01 09:00 EST to 2026-12-02 09:00 EST (24 h)",
		"Projects read: 2 of 2",
		"> First run against this state file",
		"| crash reports | 3 |", "| crash groups | 2 |", "| adapters that crashed | 3 |", "| organizations | 2 |",
		"## What changed (0)\n\n" + noChange,
		"<a id=\"g1\"></a>\n\n### 1. panic: runtime error: invalid memory address or nil pointer dereference in `falconcloud.(*FalconCloudAdapter).handleStream`\n",
		"- Crashes: 2 crashes on 2 adapters in 1 organization",
		"- First frame in our code: `falconcloud.(*FalconCloudAdapter).handleStream` at `falconcloud/client.go:210` (in v1.32.69)",
		"- Versions: v1.32.69 (2)", "- Adapter types: falconcloud (2)", "- Runtime: go1.27.4 linux/amd64 (2)",
		"- Seen: 2026-12-02 06:00 EST to 2026-12-02 07:00 EST",
		"  - `org-1 / host-a` (1)",
		"### 2. fatal error: concurrent map writes in `o365.(*Office365Adapter).track`\n",
		"goroutine 13 [running]:",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks %q", want)
		}
	}
	if len(g.filters) != 2 || g.filters[0] != defaultQuery+` AND timestamp>="2026-12-01T14:00:00Z" AND timestamp<"2026-12-02T14:00:00Z"` {
		t.Fatalf("filters: %q", g.filters)
	}

	// Two days later, after a missed day: the run reads from where the last
	// one stopped, and says what is new.
	later := now.Add(48 * time.Hour)
	g.filters = nil
	g.entries = map[string][]map[string]any{
		"region-a": {entry(later.Add(-30*time.Hour), "org-1", "host-a", withHeader("v1.32.69", "falconcloud", nilDeref))},
		"region-b": {entry(later.Add(-time.Hour), "org-3", "host-d", withHeader("v1.32.69", "file", deadlock))},
	}
	code, _, stderr = runTool(t, g, later, "--project", "region-a,region-b", "--out-dir", dir)
	if code != exitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	report = readFile(t, filepath.Join(dir, "2026-12-04.md"))
	if !strings.Contains(g.filters[0], `timestamp>="2026-12-02T14:00:00Z"`) || !strings.Contains(report, "(48 h)") {
		t.Fatalf("the missed day was not read: %q", g.filters)
	}
	if strings.Contains(report, "First run") {
		t.Fatal("a second run called itself the first")
	}
	changed := report[strings.Index(report, "## What changed"):strings.Index(report, "## Crash groups")]
	if !strings.Contains(changed, "## What changed (1)") || !strings.Contains(changed, "- **NEW** [fatal error: all goroutines are asleep - deadlock! in `main.main`](#g") ||
		strings.Contains(changed, "nil pointer") {
		t.Fatalf("what changed:\n%s", changed)
	}

	// An explicit window is not stretched.
	g.filters = nil
	if code, _, stderr = runTool(t, g, later.Add(72*time.Hour), "--project", "region-a", "--out-dir", dir, "--hours", "6", "--dry-run"); code != exitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if !strings.Contains(g.filters[0], `timestamp>="2026-12-07T08:00:00Z"`) {
		t.Fatalf("explicit window: %q", g.filters)
	}
}

func TestRunFailures(t *testing.T) {
	t.Setenv(projectsEnv, "")
	now := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	one := []map[string]any{entry(now.Add(-time.Hour), "org-1", "host-a", withHeader("v1.32.69", "falconcloud", nilDeref))}

	// No project: nothing to read.
	dir := t.TempDir()
	if code, _, stderr := runTool(t, &fakeGcloud{}, now, "--out-dir", dir); code != exitUsage || !strings.Contains(stderr, projectsEnv) {
		t.Fatalf("no project: exit %d, %q", code, stderr)
	}
	// The projects can come from the environment.
	t.Setenv(projectsEnv, "region-a")
	if code, _, stderr := runTool(t, &fakeGcloud{entries: map[string][]map[string]any{"region-a": one}}, now, "--out-dir", dir, "--dry-run"); code != exitOK {
		t.Fatalf("project from the environment: exit %d, %q", code, stderr)
	}
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Fatalf("a dry run wrote %d file(s)", len(files))
	}
	t.Setenv(projectsEnv, "")

	// One project fails: the report has the other, says so, and no state is
	// saved, so the next run reads this window again.
	g := &fakeGcloud{entries: map[string][]map[string]any{"region-a": one},
		stderr: map[string]string{"region-b": "ERROR: (gcloud.logging.read) PERMISSION_DENIED: no access\n"}}
	code, stdout, _ := runTool(t, g, now, "--project", "region-a,region-b", "--out-dir", dir)
	if code != exitPartial || !strings.HasPrefix(stdout, "wrote ") {
		t.Fatalf("a failed project: exit %d, stdout %q", code, stdout)
	}
	report := readFile(t, filepath.Join(dir, "latest.md"))
	if !strings.Contains(report, "Projects read: 1 of 2") || !strings.Contains(report, "**Failed to read `region-b`**: ERROR: (gcloud.logging.read) PERMISSION_DENIED: no access") {
		t.Fatalf("report:\n%s", report)
	}
	if _, err := os.Stat(filepath.Join(dir, "state.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("state saved after a failed read: %v", err)
	}

	// No credentials: nothing is written at all.
	dir = t.TempDir()
	g = &fakeGcloud{stderr: map[string]string{"region-a": "ERROR: (gcloud.logging.read) There was a problem refreshing your current auth tokens\nPlease run:\n\n  $ gcloud auth login\n"}}
	if code, stdout, _ := runTool(t, g, now, "--project", "region-a", "--out-dir", dir); code != exitAuth || stdout != "" {
		t.Fatalf("no credentials: exit %d, stdout %q", code, stdout)
	}
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Fatalf("%d file(s) written without credentials", len(files))
	}

	// No gcloud.
	noGcloud := func(string, ...string) ([]byte, []byte, error) {
		return nil, nil, &exec.Error{Name: "gcloud", Err: exec.ErrNotFound}
	}
	var out, errOut bytes.Buffer
	if code := mainWith([]string{"--project", "region-a", "--out-dir", dir}, &out, &errOut, noGcloud, now); code != exitUsage || !strings.Contains(errOut.String(), "gcloud is not on PATH") {
		t.Fatalf("no gcloud: exit %d, %q", code, errOut.String())
	}

	// A damaged state file is not a first run, and is not overwritten.
	state := filepath.Join(dir, "state.json")
	if err := os.WriteFile(state, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	g = &fakeGcloud{entries: map[string][]map[string]any{"region-a": one}}
	if code, _, _ := runTool(t, g, now, "--project", "region-a", "--out-dir", dir); code != exitPartial || readFile(t, state) != "{" {
		t.Fatalf("damaged state: exit %d", code)
	}
}

func TestRunReadsAFile(t *testing.T) {
	t.Setenv(projectsEnv, "")
	now := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	// The same entry twice, as two overlapping exports would hold it, and a
	// report whose text would break out of the code fence.
	e := entry(now.Add(-time.Hour), "org-1", "host-a", withHeader("v1.32.69", "syslog", "panic: bad input ```\n\n"+indexOutOfRange(7, 90)[strings.Index(indexOutOfRange(7, 90), "goroutine"):]))
	data, _ := json.Marshal([]map[string]any{e, e})
	input := filepath.Join(dir, "entries.json")
	if err := os.WriteFile(input, data, 0600); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	never := func(string, ...string) ([]byte, []byte, error) { t.Fatal("gcloud was run"); return nil, nil, nil }
	if code := mainWith([]string{"--input", input, "--dry-run", "--out-dir", dir}, &out, &errOut, never, now); code != exitOK {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	report := out.String()
	if !strings.Contains(report, "| crash reports | 1 |") {
		t.Fatalf("a repeated entry was counted twice:\n%s", report)
	}
	if strings.Count(report, "```") != 2 {
		t.Fatalf("the report's text broke the code fence:\n%s", report)
	}
}

func TestRenderRegressionAndLongOutput(t *testing.T) {
	now := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	crashes := crashesOf(nilDeref+strings.Repeat("\ngoroutine 9 [chan receive]:\nx.y()\n\tx/y.go:1 +0x1\n", 40), 1)
	crashes[0].Version, crashes[0].Time, crashes[0].Truncated = "v1.32.70", now, true
	gs := groupCrashes(crashes)
	matchKnownBugs(gs, []KnownBug{{ID: "falcon-nil", Title: "nil stream", Frame: "handleStream", FixedIn: "v1.32.70", URL: "https://example.com/1"}})
	report := render(&Run{Now: now, Start: now.Add(-24 * time.Hour), Projects: []string{"p"}, Failed: map[string]string{}, Groups: gs})
	for _, want := range []string{
		"| a **regression** of a known issue | 1 |", " **REGRESSION**\n",
		"- Known issue: nil stream (`falcon-nil`), fixed in v1.32.70 and **still crashing in a release that has the fix** — https://example.com/1",
		", cut at the size limit:", "more lines\n```",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks %q", want)
		}
	}
	if n := strings.Count(report, "\n"); n > 120 {
		t.Fatalf("a long report was not cut: %d lines", n)
	}
	// A reason with brackets and backticks stays inside its link and title.
	gs = groupCrashes(crashesOf("panic: bad `key` [7]\n\n"+deadlock[strings.Index(deadlock, "goroutine"):], 1))
	gs[0].Badge = "NEW"
	report = render(&Run{Now: now, Start: now.Add(-24 * time.Hour), Projects: []string{"p"}, Failed: map[string]string{}, Groups: gs})
	if !strings.Contains(report, "- **NEW** [panic: bad 'key' \\[7\\] in `main.main`](#g1): 1 crash on 1 adapter in 1 organization\n") {
		t.Fatalf("what changed:\n%s", report)
	}
	empty := render(&Run{Now: now, Start: now.Add(-24 * time.Hour), Projects: []string{"p"}, Failed: map[string]string{}})
	if !strings.Contains(empty, "No crash report in the window.") || !strings.Contains(empty, noChange) {
		t.Fatalf("empty report:\n%s", empty)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
