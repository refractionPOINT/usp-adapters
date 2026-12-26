package main

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeConfWatcher stands in for the connection to a cloud config.
type fakeConfWatcher struct {
	closeOnce sync.Once
	closed    chan struct{}
}

func (w *fakeConfWatcher) Close() error {
	w.closeOnce.Do(func() { close(w.closed) })
	return nil
}

// WatchForChanges blocks until the watcher is closed, like the real one
// polls until it is.
func (w *fakeConfWatcher) WatchForChanges(time.Duration, func(map[string]interface{})) error {
	<-w.closed
	return nil
}

type startedRun struct {
	method     string
	config     Configuration
	showConfig bool
}

type runRecorder struct {
	mu   sync.Mutex
	runs []startedRun
	err  error
	// adapters are those that started.
	adapters []*fakeAdapter
}

func (r *runRecorder) run(method string, c Configuration, showConfig bool) (USPClient, chan struct{}, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runs = append(r.runs, startedRun{method, c, showConfig})
	if r.err != nil {
		return nil, nil, r.err
	}
	a := &fakeAdapter{method: method, config: c, chRunning: make(chan struct{})}
	r.adapters = append(r.adapters, a)
	return a, a.chRunning, nil
}

func (r *runRecorder) methods() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := []string{}
	for _, s := range r.runs {
		out = append(out, s.method)
	}
	return out
}

func newTestConfigStarter(t *testing.T, cloudData map[string]interface{}) (*configStarter, *runRecorder, *fakeConfWatcher) {
	t.Helper()
	rec := &runRecorder{}
	w := &fakeConfWatcher{closed: make(chan struct{})}
	set := newAdapterSet()
	t.Cleanup(func() {
		_ = set.closeAll()
		_ = w.Close()
	})
	return &configStarter{
		set: set,
		newWatcher: func(oid, confGUID string) (confWatcher, map[string]interface{}, error) {
			return w, cloudData, nil
		},
		run: rec.run,
	}, rec, w
}

func cloudManaged() *Configuration {
	c := &Configuration{}
	c.Cloud.OID = "test-oid"
	c.Cloud.ConfGUID = "test-guid"
	return c
}

func TestCloudSensorTypeDoesNotChangeLaterConfigs(t *testing.T) {
	starter, rec, _ := newTestConfigStarter(t, map[string]interface{}{
		"sensor_type": "pubsub",
		"pubsub":      map[string]interface{}{"sub_name": "s"},
	})

	if err := starter.startConfig("syslog", cloudManaged()); err != nil {
		t.Fatal(err)
	}
	if err := starter.startConfig("syslog", &Configuration{}); err != nil {
		t.Fatal(err)
	}

	got := rec.methods()
	if len(got) != 2 || got[0] != "pubsub" || got[1] != "syslog" {
		t.Fatalf("adapter types started = %v, want [pubsub syslog]", got)
	}
	if trackedCount(starter.set) != 2 {
		t.Fatalf("%d adapters in the set, want 2", trackedCount(starter.set))
	}
}

func TestCloudManagedConfigIsAppliedOverLocalConfig(t *testing.T) {
	starter, rec, _ := newTestConfigStarter(t, map[string]interface{}{
		"sensor_type": "syslog",
		"syslog":      map[string]interface{}{"port": 1514},
	})
	local := cloudManaged()
	local.Healthcheck = 8080

	if err := starter.startConfig("stdin", local); err != nil {
		t.Fatal(err)
	}

	if len(rec.runs) != 1 {
		t.Fatalf("%d adapters started, want 1", len(rec.runs))
	}
	run := rec.runs[0]
	if run.method != "syslog" || run.config.Syslog.Port != 1514 {
		t.Errorf("started %s with port %d, want the cloud config", run.method, run.config.Syslog.Port)
	}
	if run.config.Healthcheck != 8080 || run.config.Cloud.OID != "test-oid" {
		t.Errorf("local config lost: healthcheck=%d cloud=%+v", run.config.Healthcheck, run.config.Cloud)
	}
	if run.showConfig {
		t.Error("show_config of the cloud config (false) was not honoured")
	}
}

func TestLocalConfigStartsWithCLIMethodAndShowsConfig(t *testing.T) {
	starter, rec, _ := newTestConfigStarter(t, nil)

	if err := starter.startConfig("syslog", &Configuration{}); err != nil {
		t.Fatal(err)
	}

	if len(rec.runs) != 1 || rec.runs[0].method != "syslog" || !rec.runs[0].showConfig {
		t.Fatalf("runs = %+v, want one syslog run showing its config", rec.runs)
	}
}

func TestStartConfigErrors(t *testing.T) {
	t.Run("conf update client", func(t *testing.T) {
		starter, rec, _ := newTestConfigStarter(t, nil)
		starter.newWatcher = func(string, string) (confWatcher, map[string]interface{}, error) {
			return nil, nil, errors.New("no such config")
		}
		if err := starter.startConfig("syslog", cloudManaged()); err == nil {
			t.Fatal("no error")
		}
		if len(rec.runs) != 0 {
			t.Fatal("an adapter started")
		}
	})
	t.Run("undecodable cloud config", func(t *testing.T) {
		starter, rec, _ := newTestConfigStarter(t, map[string]interface{}{
			"sensor_type": "syslog",
			"syslog":      map[string]interface{}{"port": "not a port"},
		})
		if err := starter.startConfig("syslog", cloudManaged()); err == nil {
			t.Fatal("no error")
		}
		if len(rec.runs) != 0 {
			t.Fatal("an adapter started")
		}
	})
	t.Run("adapter start", func(t *testing.T) {
		starter, rec, _ := newTestConfigStarter(t, nil)
		rec.err = errors.New("bad port")
		if err := starter.startConfig("syslog", &Configuration{}); err == nil {
			t.Fatal("no error")
		}
		if trackedCount(starter.set) != 0 {
			t.Fatal("a failed adapter is in the set")
		}
	})
}

// This is how the Windows service runs: a cloud-managed config is fetched and
// its adapter runs until the service is told to stop.
func TestRunUntilStoppedRunsCloudManagedConfigUntilStop(t *testing.T) {
	starter, rec, _ := newTestConfigStarter(t, map[string]interface{}{
		"sensor_type": "syslog",
		"syslog":      map[string]interface{}{"port": 1514},
	})
	starter.hideConfig = true
	stop := make(chan struct{})
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- starter.runUntilStopped("cloud", []*Configuration{cloudManaged(), {}}, stop, func() { close(started) })
	}()

	select {
	case <-started:
	case err := <-done:
		t.Fatalf("returned before it was told to stop: %v", err)
	case <-time.After(failAfter):
		t.Fatal("did not start")
	}
	if got := rec.methods(); len(got) != 2 || got[0] != "syslog" {
		t.Fatalf("adapter types started = %v, want the one of the cloud config first", got)
	}
	if rec.runs[0].config.Syslog.Port != 1514 {
		t.Errorf("port %d, want the one of the cloud config", rec.runs[0].config.Syslog.Port)
	}
	if rec.runs[1].showConfig {
		t.Error("the config is shown")
	}
	if n := trackedCount(starter.set); n != 2 {
		t.Fatalf("%d adapters running, want 2", n)
	}

	close(stop)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(failAfter):
		t.Fatal("did not stop")
	}
	for i, a := range rec.adapters {
		if a.closes() != 1 {
			t.Errorf("adapter %d closed %d times, want 1", i, a.closes())
		}
	}
}

func TestRunUntilStoppedReturnsWhenAnAdapterStops(t *testing.T) {
	starter, rec, _ := newTestConfigStarter(t, nil)
	done := make(chan error, 1)
	go func() {
		done <- starter.runUntilStopped("syslog", []*Configuration{{}, {}}, make(chan struct{}), func() {
			rec.adapters[1].stop()
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(failAfter):
		t.Fatal("still running")
	}
	if rec.adapters[0].closes() != 1 {
		t.Error("the other adapter was left running")
	}
}

func TestRunUntilStoppedClosesWhatStartedWhenOneFails(t *testing.T) {
	starter, rec, _ := newTestConfigStarter(t, nil)
	starter.newWatcher = func(string, string) (confWatcher, map[string]interface{}, error) {
		return nil, nil, errors.New("no such config")
	}
	err := starter.runUntilStopped("syslog", []*Configuration{{}, cloudManaged()}, make(chan struct{}), func() {
		t.Error("reported as started")
	})
	if err == nil {
		t.Fatal("no error")
	}
	if len(rec.adapters) != 1 || rec.adapters[0].closes() != 1 {
		t.Error("the adapter that started was left running")
	}
}
