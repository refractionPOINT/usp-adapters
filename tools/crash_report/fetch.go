package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// defaultQuery is the message the cloud logs a crash report with.
const defaultQuery = `"Received adapter crash report"`

// errAuth is a read refused for who we are, not for what we asked.
var errAuth = errors.New("gcloud has no usable credentials")

// runner runs a command and returns what it printed.
type runner func(name string, args ...string) (stdout []byte, stderr []byte, err error)

func execRunner(name string, args ...string) ([]byte, []byte, error) {
	cmd := exec.Command(name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	return stdout.Bytes(), stderr.Bytes(), err
}

// logEntry is a Cloud Logging entry, as `gcloud logging read --format=json`
// prints it.
type logEntry struct {
	Timestamp   time.Time `json:"timestamp"`
	JSONPayload struct {
		Message string         `json:"message"`
		Data    map[string]any `json:"lc_data"`
	} `json:"jsonPayload"`
}

// fetchProject reads the crash reports one project logged in [start, end).
func fetchProject(run runner, project string, query string, start time.Time, end time.Time) ([]logEntry, error) {
	filter := fmt.Sprintf(`%s AND timestamp>="%s" AND timestamp<"%s"`, query,
		start.UTC().Format(time.RFC3339), end.UTC().Format(time.RFC3339))
	stdout, stderr, err := run("gcloud", "logging", "read", filter, "--project="+project,
		"--limit=100000", "--format=json(timestamp,jsonPayload.message,jsonPayload.lc_data)")
	if errors.Is(err, exec.ErrNotFound) {
		return nil, err
	}
	if err != nil {
		reason := lastLine(string(stderr))
		if reason == "" {
			reason = err.Error()
		}
		if isAuthFailure(string(stderr)) {
			return nil, fmt.Errorf("%w: %s", errAuth, reason)
		}
		return nil, errors.New(reason)
	}
	return decodeEntries(stdout)
}

func decodeEntries(data []byte) ([]logEntry, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, nil
	}
	entries := []logEntry{}
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("unreadable log entries: %v", err)
	}
	return entries, nil
}

func isAuthFailure(stderr string) bool {
	stderr = strings.ToLower(stderr)
	for _, sign := range []string{"gcloud auth login", "reauthentication", "do not currently have an active account", "invalid_grant"} {
		if strings.Contains(stderr, sign) {
			return true
		}
	}
	return false
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return strings.TrimSpace(lines[len(lines)-1])
}

// toCrashes turns log entries into crashes, dropping the entries that carry
// no report and the ones already seen (two projects can hold the same entry).
func toCrashes(project string, entries []logEntry, seen map[[32]byte]bool) []*Crash {
	crashes := []*Crash{}
	for _, e := range entries {
		data := e.JSONPayload.Data
		report := str(data["report"])
		if strings.TrimSpace(report) == "" {
			continue
		}
		c := &Crash{
			Time:       e.Timestamp,
			Project:    project,
			Oid:        str(data["oid"]),
			Hostname:   str(data["hostname"]),
			Platform:   rePlatform.FindString(str(data["platform"])),
			SeedKey:    str(data["seed_key"]),
			InstanceID: str(data["instance_id"]),
		}
		c.Truncated, _ = data["is_truncated"].(bool)
		id := sha256.Sum256([]byte(c.Oid + "\x00" + c.SeedKey + "\x00" + c.Hostname + "\x00" + e.Timestamp.UTC().Format(time.RFC3339Nano) + "\x00" + report))
		if seen[id] {
			continue
		}
		seen[id] = true
		parseReport(c, report)
		crashes = append(crashes, c)
	}
	return crashes
}

func str(v any) string {
	s, _ := v.(string)
	return s
}
