// Command crash_report writes a report of the adapter crashes the cloud
// received, and says which of them are new since its previous run.
//
// See README.md next to this file.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// What the process exits with. The numbers match the sensor's crash report,
// so one habit serves both.
const (
	exitOK      = 0
	exitPartial = 1 // a project could not be read; the report has the others
	exitUsage   = 2 // no project named, or no gcloud
	exitAuth    = 4 // gcloud has no usable credentials: nothing was written
)

const (
	projectsEnv = "USP_CRASH_PROJECTS"
	// maxCatchUp is how far back a run reaches for what a missed run left.
	maxCatchUp = 7 * 24 * time.Hour
)

type options struct {
	projects []string
	hours    float64
	// isHoursSet: the window was asked for, so it is not stretched back to
	// the previous run.
	isHoursSet bool
	outDir     string
	state      string
	query      string
	input      string
	isDryRun   bool
}

func main() {
	os.Exit(mainWith(os.Args[1:], os.Stdout, os.Stderr, execRunner, time.Now()))
}

func parseOptions(args []string, stderr io.Writer) (*options, error) {
	o := &options{}
	projects := ""
	home, _ := os.UserHomeDir()
	fs := flag.NewFlagSet("crash_report", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&projects, "project", os.Getenv(projectsEnv), "GCP projects to read, comma separated (default: $"+projectsEnv+")")
	fs.Float64Var(&o.hours, "hours", 24, "how far back to read; without it, a run also reads what a missed run left")
	fs.StringVar(&o.outDir, "out-dir", filepath.Join(home, "adapter-crashes"), "where the report is written")
	fs.StringVar(&o.state, "state", "", "state file compared against (default: <out-dir>/state.json)")
	fs.StringVar(&o.query, "query", defaultQuery, "Cloud Logging filter that selects the crash reports")
	fs.StringVar(&o.input, "input", "", "read log entries from this JSON file instead of gcloud")
	fs.BoolVar(&o.isDryRun, "dry-run", false, "print the report, write nothing")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	fs.Visit(func(f *flag.Flag) { o.isHoursSet = o.isHoursSet || f.Name == "hours" })
	for _, p := range strings.Split(projects, ",") {
		if p = strings.TrimSpace(p); p != "" {
			o.projects = append(o.projects, p)
		}
	}
	if o.hours <= 0 {
		return nil, errors.New("--hours must be positive")
	}
	if o.state == "" {
		o.state = filepath.Join(o.outDir, "state.json")
	}
	if o.input != "" {
		o.projects = []string{"input"}
	}
	if len(o.projects) == 0 {
		return nil, errors.New("no project to read: pass --project or set " + projectsEnv)
	}
	return o, nil
}

func mainWith(args []string, stdout io.Writer, stderr io.Writer, run runner, now time.Time) int {
	o, err := parseOptions(args, stderr)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stderr, "crash_report:", err)
		}
		return exitUsage
	}
	prev, err := loadState(o.state)
	if err != nil {
		// A state we cannot read is not a first run: do not overwrite it.
		fmt.Fprintf(stderr, "crash_report: cannot read the state file %s: %v\n", o.state, err)
		return exitPartial
	}
	r := &Run{Now: now, Projects: o.projects, Failed: map[string]string{}, IsFirstRun: prev == nil}
	r.Start = now.Add(-time.Duration(o.hours * float64(time.Hour)))
	if !o.isHoursSet && prev != nil && !prev.ReadUntil.IsZero() && prev.ReadUntil.Before(r.Start) {
		r.Start = prev.ReadUntil
		if oldest := now.Add(-maxCatchUp); r.Start.Before(oldest) {
			r.Start = oldest
		}
		fmt.Fprintf(stderr, "the previous run read until %s: reading from there\n", r.Start.In(now.Location()).Format(timeLayout))
	}

	crashes, seen := []*Crash{}, map[[32]byte]bool{}
	for _, project := range o.projects {
		entries, err := readEntries(o, run, project, r.Start, now)
		if errors.Is(err, exec.ErrNotFound) {
			fmt.Fprintln(stderr, "crash_report: gcloud is not on PATH")
			return exitUsage
		}
		if errors.Is(err, errAuth) {
			fmt.Fprintf(stderr, "crash_report: %v\n", err)
			return exitAuth
		}
		if err != nil {
			fmt.Fprintf(stderr, "failed to read %s: %v\n", project, err)
			r.Failed[project] = err.Error()
			continue
		}
		found := toCrashes(project, entries, seen)
		fmt.Fprintf(stderr, "%s: %d crash reports\n", project, len(found))
		crashes = append(crashes, found...)
	}

	bugs, err := loadKnownBugs(knownBugsJSON)
	if err != nil {
		fmt.Fprintf(stderr, "crash_report: known_bugs.json is unreadable: %v\n", err)
		return exitPartial
	}
	r.Groups = groupCrashes(crashes)
	badge(r.Groups, prev, r.windowHours())
	matchKnownBugs(r.Groups, bugs)
	report := render(r)

	if o.isDryRun {
		fmt.Fprint(stdout, report)
	} else {
		path, err := writeReport(o.outDir, report, now)
		if err != nil {
			fmt.Fprintln(stderr, "crash_report:", err)
			return exitPartial
		}
		// A run that missed a project saves no state: the next one reads the
		// same window again instead of calling the missing crashes new later.
		// Nor does a run that read a file: what the file holds is not what
		// the cloud logged in this window.
		if len(r.Failed) == 0 && o.input == "" {
			if err := saveState(o.state, r.Groups, now, r.windowHours()); err != nil {
				fmt.Fprintln(stderr, "crash_report: cannot save the state:", err)
				return exitPartial
			}
		}
		fmt.Fprintf(stdout, "wrote %s\n", path)
	}
	if len(r.Failed) > 0 {
		return exitPartial
	}
	return exitOK
}

func readEntries(o *options, run runner, project string, start time.Time, end time.Time) ([]logEntry, error) {
	if o.input != "" {
		data, err := os.ReadFile(o.input)
		if err != nil {
			return nil, err
		}
		return decodeEntries(data)
	}
	return fetchProject(run, project, o.query, start, end)
}

// writeReport writes the report under its date, and again as latest.md.
func writeReport(dir string, report string, now time.Time) (string, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	path := filepath.Join(dir, now.Format("2006-01-02")+".md")
	for _, p := range []string{path, filepath.Join(dir, "latest.md")} {
		if err := os.WriteFile(p, []byte(report), 0600); err != nil {
			return "", err
		}
	}
	return path, nil
}
