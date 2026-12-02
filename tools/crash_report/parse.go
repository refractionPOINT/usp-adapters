package main

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// reportTitle is the first line of a report. The header follows it, one
// "key: value" per line, and an empty line ends it: what comes after is what
// the Go runtime printed while dying. It must stay in step with
// crashReportHeader and readCrashReport in containers/general/crash_report.go.
const reportTitle = "usp-adapter crash report\n"

// ownModule is the import path prefix of this repository's code. A release
// is built with -trimpath, so it is also the prefix of its file paths.
const (
	ownModule = "github.com/refractionPOINT/usp-adapters/"
	ownOrg    = "github.com/refractionPOINT/"
)

// Frame is one function of a goroutine stack.
type Frame struct {
	Func string // import path qualified, without its arguments
	File string
	Line int
}

// Location is the frame's source position, relative to its module when the
// module is ours.
func (f Frame) Location() string {
	file := f.File
	for _, prefix := range []string{ownModule, ownOrg} {
		if i := strings.Index(file, prefix); i >= 0 {
			file = file[i+len(prefix):]
			break
		}
	}
	if f.Line == 0 {
		return file
	}
	return file + ":" + strconv.Itoa(f.Line)
}

// ShortFunc drops the import path of our own module from the function name.
func (f Frame) ShortFunc() string {
	return strings.TrimPrefix(strings.TrimPrefix(f.Func, ownModule), ownOrg)
}

// Crash is one crash report as the cloud logged it.
type Crash struct {
	Time       time.Time
	Project    string
	Oid        string
	Hostname   string
	Platform   string
	SeedKey    string
	InstanceID string
	Truncated  bool

	// From the header the adapter wrote when the crashed run started.
	Version     string
	Revision    string
	Runtime     string // "go1.27.4 linux/amd64"
	AdapterType string
	Started     string
	Crashed     string // when the runtime last wrote to the crash file

	// From what the Go runtime printed.
	Reason string  // "panic: ..." or "fatal error: ...", first line only
	Signal string  // "[signal SIGSEGV: ...]" when there is one
	Stack  []Frame // the first goroutine printed: the faulting one
	Own    *Frame  // first frame of Stack in our code, nil when there is none
	Output string  // the runtime's output, whole
}

var (
	reGoroutine = regexp.MustCompile(`^goroutine \d+ .*\[.*\]:$`)
	// "\tfile.go:12 +0x1f", and after a fatal signal also
	// " fp=0x... sp=0x... pc=0x...".
	reFileLine  = regexp.MustCompile(`^\t(.+?):(\d+)(?: .*)?$`)
	reCreatedBy = regexp.MustCompile(`^created by (.+?)(?: in goroutine \d+)?$`)
	reHex       = regexp.MustCompile(`0x[0-9a-fA-F]+`)
	reNumber    = regexp.MustCompile(`\d+`)
)

// headerFields is the shape of each header field, as
// containers/general/crash_report.go writes it.
var headerFields = map[string]*regexp.Regexp{
	// A release tag, a module pseudo-version, or a development build.
	"version":  regexp.MustCompile(`^(v?\d+\.\d+\.\d+([-+][0-9A-Za-z.+-]{1,80})?|\(devel\))$`),
	"revision": regexp.MustCompile(`^[0-9a-f]{7,40}(\+modified)?$`),
	// "go1.27.4 linux/amd64", or "go1.27.4 X:nocoverageredesign linux/amd64"
	// for a toolchain built with experiments.
	"runtime": regexp.MustCompile(`^[0-9A-Za-z.+-]{1,40}( X:[0-9A-Za-z,_]{1,80})? [a-z0-9]{1,20}/[a-z0-9]{1,20}$`),
	"adapter": regexp.MustCompile(`^[a-z0-9_]{1,64}$`),
	"started": regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$`),
	"crashed": regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$`),
}

// rePlatform is what a platform name looks like. The platform comes from the
// connection header, which the adapter's operator controls.
var rePlatform = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// oneLine makes text from a report safe to place in a line of ours: no line
// break or control character, no backtick that would end a code span, and no
// more than max characters, cut between two of them.
func oneLine(s string, max int) string {
	s = strings.Map(func(r rune) rune {
		switch {
		case r == '`':
			return '\''
		case r < ' ' || r == 0x7f || r == utf8.RuneError:
			return ' '
		}
		return r
	}, strings.ToValidUTF8(s, " "))
	if r := []rune(s); len(r) > max {
		return string(r[:max]) + "…"
	}
	return s
}

// parseReport fills the fields of c that come from the report text.
func parseReport(c *Crash, report string) {
	report = strings.ReplaceAll(report, "\r\n", "\n")
	header, output := "", report
	if rest, isOurs := strings.CutPrefix(report, reportTitle); isOurs {
		var hasEnd bool
		if header, output, hasEnd = strings.Cut(rest, "\n\n"); !hasEnd {
			// Cut inside the header: there is no output.
			header, output = rest, ""
		}
	}
	for _, line := range strings.Split(header, "\n") {
		key, value, ok := strings.Cut(line, ": ")
		if !ok {
			continue
		}
		// The header is written by the adapter, but a report is whatever
		// the holder of an installation key chose to send: a field is kept
		// only in the shape the adapter gives it.
		if re := headerFields[key]; re == nil || !re.MatchString(value) {
			continue
		}
		switch key {
		case "version":
			c.Version = value
		case "revision":
			c.Revision = value
		case "runtime":
			c.Runtime = value
		case "adapter":
			c.AdapterType = value
		case "started":
			c.Started = value
		case "crashed":
			c.Crashed = value
		}
	}
	c.Output = output

	lines := strings.Split(output, "\n")
	firstText := ""
	for _, line := range lines {
		switch {
		case c.Reason == "" && (strings.HasPrefix(line, "panic: ") || strings.HasPrefix(line, "fatal error: ")):
			c.Reason = line
		case c.Signal == "" && strings.HasPrefix(line, "[signal "):
			c.Signal = line
		case firstText == "" && strings.TrimSpace(line) != "":
			firstText = line
		}
		if reGoroutine.MatchString(line) {
			break
		}
	}
	if c.Reason == "" {
		// Not a shape we know: keep what the runtime said first.
		c.Reason = firstText
	}
	c.Stack = parseFirstGoroutine(lines)
	c.Own = firstOwnFrame(c.Stack)
}

// parseFirstGoroutine reads the frames of the first goroutine in the output.
// The runtime prints the goroutine that panicked or faulted first.
func parseFirstGoroutine(lines []string) []Frame {
	start := -1
	for i, line := range lines {
		if reGoroutine.MatchString(line) {
			start = i + 1
			break
		}
	}
	if start < 0 {
		return nil
	}
	frames := []Frame{}
	for i := start; i < len(lines) && strings.TrimSpace(lines[i]) != ""; i++ {
		line := lines[i]
		if strings.HasPrefix(line, "\t") {
			continue // A position with no function before it: a cut report.
		}
		f := Frame{Func: frameFunc(line)}
		if i+1 < len(lines) {
			if m := reFileLine.FindStringSubmatch(lines[i+1]); m != nil {
				f.File = m[1]
				f.Line, _ = strconv.Atoi(m[2])
				i++
			}
		}
		frames = append(frames, f)
	}
	return frames
}

// frameFunc is the function named by a stack line, without its arguments.
func frameFunc(line string) string {
	if m := reCreatedBy.FindStringSubmatch(line); m != nil {
		return m[1]
	}
	// "pkg.(*T).Method(0xc000012345, 0x1)" or "pkg.Func(...)": the arguments
	// are the last parenthesized group.
	if strings.HasSuffix(line, ")") {
		if i := strings.LastIndex(line, "("); i > 0 {
			return line[:i]
		}
	}
	return line
}

// firstOwnFrame is the first frame in this repository's code, and failing
// that the first in any of our modules (the client library).
func firstOwnFrame(stack []Frame) *Frame {
	for _, isOurs := range []func(Frame) bool{
		func(f Frame) bool { return strings.HasPrefix(f.Func, ownModule) || strings.HasPrefix(f.Func, "main.") },
		func(f Frame) bool { return strings.HasPrefix(f.Func, ownOrg) },
	} {
		for i := range stack {
			if isOurs(stack[i]) {
				return &stack[i]
			}
		}
	}
	return nil
}

// normalizeReason removes what changes from one occurrence of a crash to the
// next: addresses, indexes, lengths.
func normalizeReason(reason string) string {
	reason = reHex.ReplaceAllString(reason, "0xN")
	reason = reNumber.ReplaceAllString(reason, "N")
	if r := []rune(reason); len(r) > 200 {
		reason = string(r[:200])
	}
	return reason
}

// groupFunc is the function a crash is grouped under: the first in our code,
// or the top of the stack when our code is not on it.
func (c *Crash) groupFunc() string {
	if c.Own != nil {
		return c.Own.Func
	}
	if len(c.Stack) > 0 {
		return c.Stack[0].Func
	}
	return ""
}

// groupKey identifies a bug across runs. The line number is left out on
// purpose: it moves from one release to the next.
func (c *Crash) groupKey() string {
	sum := sha256.Sum256([]byte(normalizeReason(c.Reason) + "\x00" + c.groupFunc()))
	return hex.EncodeToString(sum[:6])
}
