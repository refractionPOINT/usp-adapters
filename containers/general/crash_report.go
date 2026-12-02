package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
)

// When the Go runtime kills the process (an unrecovered panic in any
// goroutine, or a fatal error like a concurrent map write), it prints the
// reason and the goroutine stacks to stderr, where they are usually lost. We
// ask it to also write them to a file. The next run finds the file and hands
// its content to LimaCharlie in the header of its first connection.
//
// The report holds what the runtime prints: the panic message, function
// names, source file:line, and call arguments as raw words. It holds no
// configuration, no environment and no memory content.

const (
	// crashReportDisableEnv turns crash reporting off: nothing is written
	// and nothing is sent.
	crashReportDisableEnv = "USP_NO_CRASH_REPORT"
	// crashReportDirEnv overrides where the crash files are kept.
	crashReportDirEnv = "USP_CRASH_DIR"

	crashReportDirName = "limacharlie-adapter"
	// crashOutputMarker ends the header we write: whatever follows it in the
	// file was written by the runtime while crashing.
	crashOutputMarker = "--- crash output ---\n"
)

// adapterVersion is the release this binary was built for, set at build time
// with -ldflags "-X main.adapterVersion=...". Empty in a development build.
var adapterVersion = ""

// pendingCrashReport is the report of a previous crash of this adapter, if
// any, shared by every USP client this process creates. Nil when there is
// none or crash reporting is off.
var pendingCrashReport *uspclient.CrashReport

var reAdapterType = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

// initCrashReporting collects the report a previous run may have left and
// arranges for a crash of this run to be recorded. Failing to do either is
// never a reason not to run.
func initCrashReporting(args []string) {
	if os.Getenv(crashReportDisableEnv) != "" {
		return
	}
	dir, err := crashReportDir()
	if err != nil {
		log("crash reporting disabled: %v", err)
		return
	}
	report, err := setupCrashReporting(dir, crashReportID(args), crashReportHeader(crashReportAdapterType(args), time.Now()))
	if err != nil {
		log("crash reporting disabled: %v", err)
	}
	if report != nil {
		log("found the report of a previous crash, it will be sent to LimaCharlie (set %s=1 to disable crash reporting)", crashReportDisableEnv)
	}
	pendingCrashReport = report
}

// crashReportAdapterType is the adapter type named on the command line, or
// empty when it cannot be told. A Windows service is started with its
// service action first ("-run:<name> <adapter type> ..."), and that is where
// a crash report matters most: a service has no stderr to read.
func crashReportAdapterType(args []string) string {
	if len(args) > 0 && strings.HasPrefix(args[0], "-") {
		args = args[1:]
	}
	if len(args) > 0 && reAdapterType.MatchString(args[0]) {
		return args[0]
	}
	return ""
}

// crashReportDir picks a directory only this user can write to: a crash file
// has a predictable name, which makes a shared temp directory unsafe for a
// process that may run as root.
func crashReportDir() (string, error) {
	if dir := os.Getenv(crashReportDirEnv); dir != "" {
		return dir, nil
	}
	if dir, err := os.UserCacheDir(); err == nil {
		return filepath.Join(dir, crashReportDirName), nil
	}
	// A service may have no home directory at all.
	exe, err := os.Executable()
	if err != nil {
		return "", errors.New("no directory available for crash files")
	}
	return filepath.Join(filepath.Dir(exe), crashReportDirName), nil
}

// crashReportID tells apart the adapters that may share a crash directory.
// Those of one machine may share the binary and differ only in arguments.
// Replicas of one deployment share both, and a volume too when USP_CRASH_DIR
// points at one, so the host name is part of it: each host or pod keeps its
// own files. The arguments can hold credentials, so only a hash is used.
func crashReportID(args []string) string {
	h := sha256.New()
	host, _ := os.Hostname()
	h.Write([]byte(host))
	h.Write([]byte{0})
	exe, _ := os.Executable()
	h.Write([]byte(exe))
	for _, arg := range args {
		h.Write([]byte{0})
		h.Write([]byte(arg))
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// crashReportHeader is what identifies the build in a report, so that its
// file:line references can be read against the right source.
func crashReportHeader(adapterType string, now time.Time) string {
	version, revision := adapterVersion, ""
	if info, ok := debug.ReadBuildInfo(); ok {
		if version == "" {
			version = info.Main.Version
		}
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				revision = s.Value
			case "vcs.modified":
				if s.Value == "true" {
					revision += "+modified"
				}
			}
		}
	}
	b := strings.Builder{}
	b.WriteString("usp-adapter crash report\n")
	fmt.Fprintf(&b, "version: %s\n", version)
	if revision != "" {
		fmt.Fprintf(&b, "revision: %s\n", revision)
	}
	fmt.Fprintf(&b, "runtime: %s %s/%s\n", runtime.Version(), runtime.GOOS, runtime.GOARCH)
	if adapterType != "" {
		fmt.Fprintf(&b, "adapter: %s\n", adapterType)
	}
	fmt.Fprintf(&b, "started: %s\n", now.UTC().Format(time.RFC3339))
	return b.String()
}

// setupCrashReporting does the work of initCrashReporting for the adapter
// `id`, keeping its files in `dir`:
//
//	crash-<id>.log      written by this run, if it crashes
//	crash-<id>.pending  the last crash, until LimaCharlie has received it
//
// A pending report is returned even when this run's crash output could not
// be set up.
func setupCrashReporting(dir string, id string, header string) (*uspclient.CrashReport, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	current := filepath.Join(dir, "crash-"+id+".log")
	pending := filepath.Join(dir, "crash-"+id+".pending")

	// The previous run crashed if the runtime wrote past our header. That
	// crash replaces an older one still waiting: when an adapter crashes in
	// a loop, the latest crash is the one to look at.
	if crashed, err := hasCrashOutput(current); err != nil {
		return nil, err
	} else if crashed {
		if err := os.Rename(current, pending); err != nil {
			return nil, err
		}
	}

	report, err := readCrashReport(pending)
	if err != nil {
		return nil, err
	}

	f, err := os.OpenFile(current, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return report, err
	}
	// The runtime gets its own duplicate of the descriptor, which shares the
	// file position: its output lands after the header.
	defer f.Close()
	if _, err := f.WriteString(header + crashOutputMarker); err != nil {
		return report, err
	}
	if err := debug.SetCrashOutput(f, debug.CrashOptions{}); err != nil {
		return report, err
	}
	return report, nil
}

func hasCrashOutput(path string) (bool, error) {
	_, output, err := readCrashFile(path)
	if err != nil {
		return false, err
	}
	return len(bytes.TrimSpace(output)) != 0, nil
}

// readCrashFile returns the header and the crash output of a crash file,
// both empty when there is no such file. It reads no more than a report can
// carry.
func readCrashFile(path string) (header []byte, output []byte, err error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, protocol.MaxCrashReportSize))
	if err != nil {
		return nil, nil, err
	}
	header, output, found := bytes.Cut(data, []byte(crashOutputMarker))
	if !found {
		// Not a file we wrote, or one cut short while writing the header.
		return nil, nil, nil
	}
	return header, output, nil
}

// readCrashReport builds the report to send from a pending crash file. The
// file is removed once the report has been delivered.
func readCrashReport(pending string) (*uspclient.CrashReport, error) {
	header, output, err := readCrashFile(pending)
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(output)) == 0 {
		os.Remove(pending)
		return nil, nil
	}
	// The runtime was the last to write to the file.
	crashed := ""
	if info, err := os.Stat(pending); err == nil {
		crashed = fmt.Sprintf("crashed: %s\n", info.ModTime().UTC().Format(time.RFC3339))
	}
	report := string(header) + crashed + "\n" + string(output)
	return uspclient.NewCrashReport(report, func() {
		os.Remove(pending)
	}), nil
}
