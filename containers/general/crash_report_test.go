package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient/protocol"
)

const crashHelperDirEnv = "USP_TEST_CRASH_HELPER_DIR"

// TestMain lets the test binary stand in for an adapter that crashes: run
// with crashHelperDirEnv set, it sets up crash reporting the way main() does
// and dies of a panic in a goroutine, which no recover() of ours can catch.
// With mainHelperVersionEnv set, it is the adapter itself: see runMain.
func TestMain(m *testing.M) {
	if version := os.Getenv(mainHelperVersionEnv); version != "" {
		adapterVersion = version
		main()
		os.Exit(0)
	}
	if dir := os.Getenv(crashHelperDirEnv); dir != "" {
		if _, err := setupCrashReporting(dir, "helper", crashReportHeader("simulator", time.Now())); err != nil {
			os.Stderr.WriteString("setupCrashReporting(): " + err.Error() + "\n")
			os.Exit(3)
		}
		wg := sync.WaitGroup{}
		wg.Add(1)
		go crashHelperPoll(nil)
		wg.Wait()
	}
	os.Exit(m.Run())
}

func crashHelperPoll(seen map[string]int) {
	seen["event"]++
}

func runCrashHelper(t *testing.T, dir string) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), crashHelperDirEnv+"="+dir)
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "assignment to entry in nil map") {
		t.Fatalf("the helper did not crash as expected: %v\n%s", err, out)
	}
}

// claimReport starts a new "run" of the adapter and returns the report it
// puts in the header of a connection the cloud refuses, which leaves the
// report undelivered. deliver connects again, this time accepted.
func claimReport(t *testing.T, dir string) (text string, deliver func()) {
	t.Helper()
	// A test that claims twice must first let go of the file the previous
	// claim pointed this process's crash output at: on Windows a file that
	// is still open cannot be renamed.
	debug.SetCrashOutput(nil, debug.CrashOptions{})
	report, err := setupCrashReporting(dir, "helper", "header of the next run\n")
	// setupCrashReporting pointed this process's own crash output at a file
	// in the test's directory. Let go of it before the directory is removed.
	t.Cleanup(func() { debug.SetCrashOutput(nil, debug.CrashOptions{}) })
	if err != nil {
		t.Fatalf("setupCrashReporting(): %v", err)
	}
	if report == nil {
		return "", func() {}
	}
	text = connectWithReport(t, report, false)
	return text, func() {
		if delivered := connectWithReport(t, report, true); delivered != text {
			t.Fatalf("the accepted connection carried a different report:\n%s", delivered)
		}
		if again := connectWithReport(t, report, true); again != "" {
			t.Fatalf("a delivered report was sent a second time:\n%s", again)
		}
	}
}

// A real crash of a real process ends up, at the next start, as a report
// that names the build, the panic and the function that panicked.
func TestCrashIsReportedByTheNextRun(t *testing.T) {
	dir := t.TempDir()
	runCrashHelper(t, dir)

	text, deliver := claimReport(t, dir)
	for _, want := range []string{
		"usp-adapter crash report\n",
		"runtime: go",
		"adapter: simulator\n",
		"started: ",
		"crashed: ",
		"panic: assignment to entry in nil map",
		"crashHelperPoll",
		"crash_report_test.go:",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the report lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, crashOutputMarker) {
		t.Errorf("the report still holds the internal marker:\n%s", text)
	}

	// Until it is delivered, the report survives restarts.
	if again, _ := claimReport(t, dir); again != text {
		t.Fatalf("the undelivered report changed across a restart:\n%s", again)
	}

	deliver()
	if _, err := os.Stat(filepath.Join(dir, "crash-helper.pending")); !os.IsNotExist(err) {
		t.Fatalf("the pending file outlived its delivery: %v", err)
	}
	if text, _ := claimReport(t, dir); text != "" {
		t.Fatalf("a delivered report was reported again:\n%s", text)
	}
}

// A run that ends without crashing leaves nothing to report.
func TestCleanRunReportsNothing(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < 2; i++ {
		if text, _ := claimReport(t, dir); text != "" {
			t.Fatalf("run %d reported a crash that did not happen:\n%s", i, text)
		}
	}
}

// A second crash before the first was delivered replaces it.
func TestLatestCrashWins(t *testing.T) {
	dir := t.TempDir()
	pending := filepath.Join(dir, "crash-helper.pending")
	current := filepath.Join(dir, "crash-helper.log")
	if err := os.WriteFile(pending, []byte("old header\n"+crashOutputMarker+"panic: old\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(current, []byte("new header\n"+crashOutputMarker+"panic: new\n"), 0600); err != nil {
		t.Fatal(err)
	}
	text, _ := claimReport(t, dir)
	if !strings.Contains(text, "panic: new") || strings.Contains(text, "panic: old") {
		t.Fatalf("expected the latest crash only:\n%s", text)
	}
}

// Files that are not ours, and reports larger than the protocol allows, are
// handled without failing the start.
func TestCrashFileBounds(t *testing.T) {
	dir := t.TempDir()
	current := filepath.Join(dir, "crash-helper.log")
	if err := os.WriteFile(current, []byte("something else entirely"), 0600); err != nil {
		t.Fatal(err)
	}
	if text, _ := claimReport(t, dir); text != "" {
		t.Fatalf("a foreign file was reported as a crash:\n%s", text)
	}

	huge := "h\n" + crashOutputMarker + "panic: big\n" + strings.Repeat("goroutine\n", protocol.MaxCrashReportSize/5)
	if err := os.WriteFile(current, []byte(huge), 0600); err != nil {
		t.Fatal(err)
	}
	text, _ := claimReport(t, dir)
	if !strings.Contains(text, "panic: big") || len(text) > protocol.MaxCrashReportSize {
		t.Fatalf("expected the start of the report, capped: %d bytes", len(text))
	}
}

func TestCrashReportIDSeparatesAdapters(t *testing.T) {
	a := crashReportID([]string{"syslog", "port=514"})
	if a != crashReportID([]string{"syslog", "port=514"}) {
		t.Fatal("the same adapter must keep its ID across runs")
	}
	if a == crashReportID([]string{"syslog", "port=515"}) {
		t.Fatal("two adapters with different arguments share an ID")
	}
	if strings.Contains(a, "514") || len(a) != 16 {
		t.Fatalf("unexpected ID %q", a)
	}
}

func TestCrashReportAdapterType(t *testing.T) {
	for want, args := range map[string][]string{
		"syslog":    {"syslog", "port=514"},
		"simulator": {"-run:my-service", "simulator", "x=1"},
		"wel":       {"-debug", "wel"},
		"":          {"config.yaml"},
	} {
		if got := crashReportAdapterType(args); got != want {
			t.Errorf("crashReportAdapterType(%q) = %q, want %q", args, got, want)
		}
	}
	for _, args := range [][]string{nil, {}, {"-run:svc"}, {"client_options.identity.oid=x"}} {
		if got := crashReportAdapterType(args); got != "" {
			t.Errorf("crashReportAdapterType(%q) = %q, want none", args, got)
		}
	}
}

func TestCrashReportingCanBeDisabled(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(crashReportDirEnv, dir)
	t.Setenv(crashReportDisableEnv, "1")
	old := pendingCrashReport
	t.Cleanup(func() { pendingCrashReport = old })
	initCrashReporting([]string{"simulator"})
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("disabled crash reporting wrote files: %v %v", entries, err)
	}
	if pendingCrashReport != nil {
		t.Fatal("disabled crash reporting holds a report")
	}
}
