//go:build windows || darwin || linux || solaris || netbsd || openbsd || freebsd
// +build windows darwin linux solaris netbsd openbsd freebsd

package usp_k8s_pods

import (
	"os"
	"path"
	"reflect"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient"
)

const (
	pod1           = "monitoring_alertmanager-prometheus-kube-prometheus-alertmanager-0_5fd1df1d-b484-435d-b497-deb676db1614"
	pod1container1 = "alertmanager"
	pod1container2 = "config-reloader"
	pod2           = "limacharlie_endpoint-0_hdaadf1d-bbbb-435d-b497-cccc76db1614"
	pod2container1 = "endpoint"
	podNot         = "limacharlie_notagoodpod-0_hdaadf1d-bbbb-435d-b497-cccc76db1614"

	// How long to wait for the engine to deliver lines that were written.
	// Only reached when lines go missing.
	deliveryTimeout = 30 * time.Second
)

// lineCollector records delivered lines per pod/container so a test can wait
// for the engine to catch up before taking its next step, instead of sleeping
// for a fixed time and hoping the watchers were fast enough.
type lineCollector struct {
	mu    sync.Mutex
	cond  *sync.Cond
	lines map[string][]string
}

func collectorKey(podDir, container string) string {
	return k8sPodPattern.FindStringSubmatch(path.Join("root", podDir))[2] + "/" + container
}

func (c *lineCollector) add(l K8sLogLine) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := l.Entity.PodName + "/" + l.Entity.ContainerName
	c.lines[k] = append(c.lines[k], l.Line)
	c.cond.Broadcast()
}

func (c *lineCollector) get(podDir, container string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.lines[collectorKey(podDir, container)]...)
}

// waitFor blocks until at least n lines were delivered for the container.
func (c *lineCollector) waitFor(t *testing.T, podDir, container string, n int) {
	t.Helper()
	// The deadline belongs to this call only, so a timer firing late cannot
	// cut short a later wait.
	expired := false
	timer := time.AfterFunc(deliveryTimeout, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		expired = true
		c.cond.Broadcast()
	})
	defer timer.Stop()

	k := collectorKey(podDir, container)
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.lines[k]) < n && !expired {
		c.cond.Wait()
	}
	if got := len(c.lines[k]); got < n {
		t.Fatalf("%s: got %d lines, want %d", k, got, n)
	}
}

// startEngine runs the engine on root and collects its lines. The returned
// function closes the engine; once it returns, every line is collected
// (Close drains each open log to EOF before closing Lines()). It also runs
// at the end of the test, so a t.Fatal does not leak the engine.
func startEngine(t *testing.T, root string, opts runtimeOptions) (*lineCollector, func()) {
	t.Helper()
	k, err := NewK8sLogProcessor(root, uspclient.ClientOptions{
		DebugLog:  func(msg string) { t.Log("DEBUG", msg) },
		OnWarning: func(msg string) { t.Log("WARN", msg) },
		OnError:   func(err error) { t.Error("ERROR", err) },
	}, opts)
	if err != nil {
		t.Fatal(err)
	}

	c := &lineCollector{lines: map[string][]string{}}
	c.cond = sync.NewCond(&c.mu)
	collected := make(chan struct{})
	go func() {
		defer close(collected)
		for l := range k.Lines() {
			c.add(l)
		}
	}()

	var once sync.Once
	closeEngine := func() {
		once.Do(func() {
			k.Close()
			<-collected
		})
	}
	t.Cleanup(closeEngine)
	return c, closeEngine
}

func writeLog(t *testing.T, root, podDir, container, name, content string) {
	t.Helper()
	dir := path.Join(root, podDir, container)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path.Join(dir, name), []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

func appendLog(t *testing.T, root, podDir, container, name, content string) {
	t.Helper()
	f, err := os.OpenFile(path.Join(root, podDir, container, name), os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
}

func requireLines(t *testing.T, c *lineCollector, podDir, container string, want ...string) {
	t.Helper()
	if got := c.get(podDir, container); !reflect.DeepEqual(got, want) {
		t.Errorf("%s: got lines %q, want %q", container, got, want)
	}
}

func TestEngine(t *testing.T) {
	root := t.TempDir()
	c, closeEngine := startEngine(t, root, runtimeOptions{
		excludePods: regexp.MustCompile(`.*notagoodpod.*`),
	})

	// A new pod appears with a log, then the container restarts into a new log.
	writeLog(t, root, pod1, pod1container1, "0.log", "test1\ntest2\ntest3\n")
	c.waitFor(t, pod1, pod1container1, 3)
	writeLog(t, root, pod1, pod1container1, "1.log", "test4\ntest5\ntest6\n")

	// A second container appears in a pod that is already watched.
	writeLog(t, root, pod1, pod1container2, "0.log", "test1\ntest2\ntest3\n")
	c.waitFor(t, pod1, pod1container2, 3)

	// An excluded pod, written before pod2 so its lines would be collected
	// by the time pod2's are if the filter did not work.
	writeLog(t, root, podNot, pod2container1, "0.log", "test1\ntest2\ntest3\n")
	writeLog(t, root, pod1, pod1container2, "1.log", "test4\ntest5\ntest6\n")
	writeLog(t, root, pod2, pod2container1, "0.log", "test1\ntest2\ntest3\n")
	c.waitFor(t, pod2, pod2container1, 3)
	writeLog(t, root, pod2, pod2container1, "1.log", "test4\ntest5\ntest6\n")

	c.waitFor(t, pod1, pod1container1, 6)
	c.waitFor(t, pod1, pod1container2, 6)
	c.waitFor(t, pod2, pod2container1, 6)

	// A pod going away stops its watchers without disturbing the others.
	if err := os.RemoveAll(path.Join(root, pod1)); err != nil {
		t.Fatal(err)
	}
	writeLog(t, root, pod2, pod2container1, "2.log", "test7\n")
	c.waitFor(t, pod2, pod2container1, 7)

	closeEngine()
	all := []string{"test1", "test2", "test3", "test4", "test5", "test6"}
	requireLines(t, c, pod1, pod1container1, all...)
	requireLines(t, c, pod1, pod1container2, all...)
	requireLines(t, c, pod2, pod2container1, append(all, "test7")...)
	if got := c.get(podNot, pod2container1); len(got) != 0 {
		t.Errorf("excluded pod shipped %d lines", len(got))
	}
}

// Logs of a previous container restart are deleted while the current log is
// still being written. That must not stop the current log's tail.
func TestOldLogRemovalKeepsCurrentLog(t *testing.T) {
	root := t.TempDir()
	c, closeEngine := startEngine(t, root, runtimeOptions{})

	writeLog(t, root, pod1, pod1container1, "0.log", "a1\n")
	c.waitFor(t, pod1, pod1container1, 1)
	writeLog(t, root, pod1, pod1container1, "1.log", "b1\n")
	c.waitFor(t, pod1, pod1container1, 2)

	if err := os.Remove(path.Join(root, pod1, pod1container1, "0.log")); err != nil {
		t.Fatal(err)
	}
	appendLog(t, root, pod1, pod1container1, "1.log", "b2\n")
	c.waitFor(t, pod1, pod1container1, 3)

	closeEngine()
	requireLines(t, c, pod1, pod1container1, "a1", "b1", "b2")
}

// The kubelet rotates a log by renaming it to N.log.<timestamp>, compressing
// older rotations, and starting a new N.log. Rotated copies hold lines that
// were already shipped, so only the new N.log is read.
func TestLogRotation(t *testing.T) {
	root := t.TempDir()
	c, closeEngine := startEngine(t, root, runtimeOptions{})

	writeLog(t, root, pod1, pod1container1, "0.log", "a1\na2\n")
	c.waitFor(t, pod1, pod1container1, 2)

	dir := path.Join(root, pod1, pod1container1)
	if err := os.Rename(path.Join(dir, "0.log"), path.Join(dir, "0.log.20261214-170000")); err != nil {
		t.Fatal(err)
	}
	writeLog(t, root, pod1, pod1container1, "0.log.20261214-160000.gz", "not a log line\n")
	writeLog(t, root, pod1, pod1container1, "0.log", "a3\n")
	c.waitFor(t, pod1, pod1container1, 3)
	appendLog(t, root, pod1, pod1container1, "0.log", "a4\n")
	c.waitFor(t, pod1, pod1container1, 4)

	closeEngine()
	requireLines(t, c, pod1, pod1container1, "a1", "a2", "a3", "a4")
}

// A pod created while the engine starts is both in the initial directory scan
// and reported by the watch. It must get one watcher, not two.
func TestPodCreatedDuringStartupIsWatchedOnce(t *testing.T) {
	for i := 0; i < 20; i++ {
		root := t.TempDir()
		writeLog(t, root, pod1, pod1container1, "0.log", "a1\n")
		c, closeEngine := startEngine(t, root, runtimeOptions{})
		// Racing the engine's initial scan on purpose.
		writeLog(t, root, pod2, pod2container1, "0.log", "b1\n")
		c.waitFor(t, pod1, pod1container1, 1)
		c.waitFor(t, pod2, pod2container1, 1)
		appendLog(t, root, pod2, pod2container1, "0.log", "b2\n")
		c.waitFor(t, pod2, pod2container1, 2)

		closeEngine()
		requireLines(t, c, pod1, pod1container1, "a1")
		requireLines(t, c, pod2, pod2container1, "b1", "b2")
		if t.Failed() {
			return
		}
	}
}

// The current log removed and created again (same name) is read again.
func TestCurrentLogRecreated(t *testing.T) {
	root := t.TempDir()
	c, closeEngine := startEngine(t, root, runtimeOptions{})

	writeLog(t, root, pod1, pod1container1, "0.log", "a1\n")
	c.waitFor(t, pod1, pod1container1, 1)
	if err := os.Remove(path.Join(root, pod1, pod1container1, "0.log")); err != nil {
		t.Fatal(err)
	}
	writeLog(t, root, pod1, pod1container1, "0.log", "a2\n")
	c.waitFor(t, pod1, pod1container1, 2)

	closeEngine()
	requireLines(t, c, pod1, pod1container1, "a1", "a2")
}

// Entries in a pod directory that are not containers come and go without
// disturbing the containers.
func TestNonContainerEntryInPod(t *testing.T) {
	root := t.TempDir()
	c, closeEngine := startEngine(t, root, runtimeOptions{})

	writeLog(t, root, pod1, pod1container1, "0.log", "a1\n")
	c.waitFor(t, pod1, pod1container1, 1)
	stray := path.Join(root, pod1, "stray")
	if err := os.WriteFile(stray, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(stray); err != nil {
		t.Fatal(err)
	}
	// One pod's events are handled in order: once a container created after
	// the stray entry delivers a line, the stray Create and Remove were seen.
	writeLog(t, root, pod1, pod1container2, "0.log", "c1\n")
	c.waitFor(t, pod1, pod1container2, 1)
	appendLog(t, root, pod1, pod1container1, "0.log", "a2\n")
	c.waitFor(t, pod1, pod1container1, 2)

	closeEngine()
	requireLines(t, c, pod1, pod1container1, "a1", "a2")
	requireLines(t, c, pod1, pod1container2, "c1")
}

// At startup the log of the latest restart is tailed, even when an older
// log was modified more recently.
func TestStartupTailsLatestRestart(t *testing.T) {
	root := t.TempDir()
	writeLog(t, root, pod1, pod1container1, "1.log", "b1\n")
	writeLog(t, root, pod1, pod1container1, "0.log", "a1\n")
	older := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path.Join(root, pod1, pod1container1, "1.log"), older, older); err != nil {
		t.Fatal(err)
	}
	c, closeEngine := startEngine(t, root, runtimeOptions{})

	c.waitFor(t, pod1, pod1container1, 1)
	appendLog(t, root, pod1, pod1container1, "1.log", "b2\n")
	c.waitFor(t, pod1, pod1container1, 2)

	closeEngine()
	requireLines(t, c, pod1, pod1container1, "b1", "b2")
}
