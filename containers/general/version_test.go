package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"testing"
)

// mainHelperVersionEnv makes the test binary stand in for a release build of
// the adapter: TestMain runs main() with this as the release version.
const mainHelperVersionEnv = "USP_TEST_MAIN_HELPER_VERSION"

// runMain runs main() in another process with the given arguments. It also
// returns the files the run left in its crash report directory.
func runMain(t *testing.T, version string, args ...string) (stdout, stderr string, exitCode int, crashFiles []os.DirEntry) {
	t.Helper()
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], args...)
	// An empty crashReportDisableEnv is the same as an unset one: the
	// environment of the test must not decide whether files are written.
	cmd.Env = append(os.Environ(), mainHelperVersionEnv+"="+version, crashReportDirEnv+"="+dir, crashReportDisableEnv+"=")
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("running main(): %v", err)
		}
	}
	crashFiles, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	return out.String(), errOut.String(), cmd.ProcessState.ExitCode(), crashFiles
}

func TestVersionFlag(t *testing.T) {
	for _, flag := range []string{"-V", "-version", "--version"} {
		t.Run(flag, func(t *testing.T) {
			stdout, stderr, code, crashFiles := runMain(t, "v9.8.7", flag)
			// Scripts read this: the version and nothing else.
			if stdout != "v9.8.7\n" || stderr != "" || code != 0 {
				t.Errorf("stdout=%q stderr=%q exit code=%d", stdout, stderr, code)
			}
			if len(crashFiles) != 0 {
				t.Errorf("asking for the version wrote crash files: %v", crashFiles)
			}
		})
	}
}

func TestStartupLogsVersion(t *testing.T) {
	// "syslog" alone has no valid configuration, so main() stops right after
	// its startup line.
	stdout, _, code, _ := runMain(t, "v9.8.7", "syslog")
	if want := "starting v9.8.7\n"; !bytes.HasPrefix([]byte(stdout), []byte(want)) {
		t.Errorf("stdout=%q, want it to start with %q", stdout, want)
	}
	if code == 0 {
		t.Error("an invalid command line exited with 0")
	}
}

func TestIsVersionRequest(t *testing.T) {
	for _, args := range [][]string{
		nil,
		{},
		{"syslog"},
		{"syslog", "--version"},
		{"version"},
		{"-v"},
		{"-debug", "wel"},
		{"-install:svc", "wel"},
		{"-remove:svc"},
		{"-run:svc", "wel"},
		{"-run:-version", "wel"},
	} {
		if isVersionRequest(args) {
			t.Errorf("%q taken for a version request", args)
		}
	}
}

func TestBuildVersion(t *testing.T) {
	old := adapterVersion
	t.Cleanup(func() { adapterVersion = old })

	adapterVersion = "v9.8.7"
	if v := buildVersion(); v != "v9.8.7" {
		t.Errorf("release build: %q", v)
	}
	adapterVersion = ""
	if v := buildVersion(); v == "" {
		t.Error("a development build has no version")
	}
}
