package main

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

// failAfter bounds how long a test waits for something that must happen.
// It is never reached when the code works.
const failAfter = 10 * time.Second

// shutdownBlockedCheck is how long a test watches that shutdown stays blocked
// behind a reload in progress.
const shutdownBlockedCheck = 100 * time.Millisecond

type fakeAdapter struct {
	method string
	config Configuration

	mu         sync.Mutex
	closeCalls int
	chRunning  chan struct{}
	stopOnce   sync.Once
}

// stop simulates the adapter ending, on its own or after Close.
func (f *fakeAdapter) stop() {
	f.stopOnce.Do(func() { close(f.chRunning) })
}

func (f *fakeAdapter) Close() error {
	f.mu.Lock()
	f.closeCalls++
	f.mu.Unlock()
	f.stop()
	return nil
}

func (f *fakeAdapter) closes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closeCalls
}

// fakeStarter starts fake adapters and records them. A start fails when
// shouldFail returns true for it.
type fakeStarter struct {
	mu         sync.Mutex
	started    []*fakeAdapter
	attempts   []string
	shouldFail func(method string, c Configuration) bool
	// gate, when set, blocks each start until it receives.
	gate chan struct{}
	// blocked, when set along with gate, receives each time a start begins
	// to wait for the gate.
	blocked chan struct{}
}

func (s *fakeStarter) start(method string, c Configuration) (USPClient, chan struct{}, error) {
	if s.gate != nil {
		if s.blocked != nil {
			s.blocked <- struct{}{}
		}
		<-s.gate
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts = append(s.attempts, method)
	if s.shouldFail != nil && s.shouldFail(method, c) {
		return nil, nil, errors.New("start failed")
	}
	a := &fakeAdapter{method: method, config: c, chRunning: make(chan struct{})}
	s.started = append(s.started, a)
	return a, a.chRunning, nil
}

func (s *fakeStarter) last() *fakeAdapter {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.started) == 0 {
		return nil
	}
	return s.started[len(s.started)-1]
}

func (s *fakeStarter) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.started)
}

func (s *fakeStarter) attempted() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.attempts...)
}

func mustDecode(t *testing.T, decode decodeConfigFunc, js string) Configuration {
	t.Helper()
	c, err := decode(mustData(t, js))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	return c
}

func mustData(t *testing.T, js string) map[string]interface{} {
	t.Helper()
	data := map[string]interface{}{}
	if err := json.Unmarshal([]byte(js), &data); err != nil {
		t.Fatalf("bad test data: %v", err)
	}
	return data
}

func isTracked(s *adapterSet, t *trackedAdapter) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.running[t]
	return ok
}

func trackedCount(s *adapterSet) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.running)
}

func waitClosed(t *testing.T, ch chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(failAfter):
		t.Fatalf("%s did not happen", what)
	}
}

func assertNoStopNotification(t *testing.T, s *adapterSet) {
	t.Helper()
	select {
	case <-s.chStopped:
		t.Fatal("a controlled stop was reported as an unexpected stop")
	default:
	}
}

const initialCloudConfig = `{
	"sensor_type": "syslog",
	"syslog": {
		"port": 1514,
		"ssl_cert": "/certs/a.pem",
		"client_options": {
			"hostname": "h1",
			"mappings": [{"event_type_path": "a"}, {"event_type_path": "b"}]
		}
	}
}`

// setupReloader runs the initial adapter the way main does and returns a
// reloader watching it.
func setupReloader(t *testing.T, localConfig []byte, starter *fakeStarter) (*adapterSet, *cloudReloader, *fakeAdapter) {
	t.Helper()
	set := newAdapterSet()
	decode := newCloudConfigDecoder(localConfig)
	initial := mustDecode(t, decode, initialCloudConfig)
	client, chRunning, err := starter.start(initial.SensorType, initial)
	if err != nil {
		t.Fatalf("initial start: %v", err)
	}
	running := set.track(client, chRunning)
	r := newCloudReloader(set, starter.start, decode, running, initial.SensorType, initial)
	return set, r, starter.last()
}

func TestCloudReloadRemovedFieldDoesNotPersist(t *testing.T) {
	starter := &fakeStarter{}
	set, r, first := setupReloader(t, nil, starter)
	firstTracked := r.current

	r.apply(mustData(t, `{"sensor_type": "syslog", "syslog": {"port": 1515, "client_options": {"hostname": "h1"}}}`))

	if first.closes() != 1 {
		t.Fatalf("previous adapter closed %d times, want 1", first.closes())
	}
	second := starter.last()
	if second == first {
		t.Fatal("no new adapter started")
	}
	c := second.config.Syslog
	if c.Port != 1515 {
		t.Errorf("port = %d, want 1515", c.Port)
	}
	if c.SslCertPath != "" {
		t.Errorf("removed ssl_cert kept its previous value %q", c.SslCertPath)
	}
	if len(c.ClientOptions.Mappings) != 0 {
		t.Errorf("removed mappings kept their previous value %v", c.ClientOptions.Mappings)
	}
	if trackedCount(set) != 1 || !isTracked(set, r.current) || r.current.client != second {
		t.Fatal("the set does not hold exactly the new adapter")
	}
	waitClosed(t, firstTracked.watchDone, "watch of the previous adapter")
	assertNoStopNotification(t, set)
}

func TestCloudReloadKeepsLocalConfig(t *testing.T) {
	local := &Configuration{}
	local.Cloud.OID = "local-oid"
	local.Cloud.ConfGUID = "local-guid"
	local.Healthcheck = 8080
	localJSON, err := json.Marshal(local)
	if err != nil {
		t.Fatalf("encoding local config: %v", err)
	}
	starter := &fakeStarter{}
	_, r, _ := setupReloader(t, localJSON, starter)

	r.apply(mustData(t, `{"sensor_type": "syslog", "syslog": {"port": 1515}}`))

	c := starter.last().config
	if c.Cloud.OID != "local-oid" || c.Cloud.ConfGUID != "local-guid" || c.Healthcheck != 8080 {
		t.Errorf("local config lost on reload: %+v healthcheck=%d", c.Cloud, c.Healthcheck)
	}
}

func TestLocalConfigEncodes(t *testing.T) {
	// main encodes the local config to apply each cloud update to it:
	// every field type of Configuration must encode.
	if _, err := json.Marshal(&Configuration{}); err != nil {
		t.Fatalf("Configuration does not encode: %v", err)
	}
}

func TestCloudReloadDecodeErrorKeepsAdapter(t *testing.T) {
	starter := &fakeStarter{}
	set, r, first := setupReloader(t, nil, starter)
	before := r.current

	r.apply(mustData(t, `{"sensor_type": "syslog", "syslog": {"port": "not a port"}}`))

	if first.closes() != 0 {
		t.Fatal("adapter was stopped for a config that does not decode")
	}
	if starter.count() != 1 {
		t.Fatalf("%d adapters started, want only the initial one", starter.count())
	}
	if r.current != before || !isTracked(set, before) {
		t.Fatal("running adapter is no longer the tracked one")
	}
	if r.config.Syslog.Port != 1514 {
		t.Fatalf("last config changed to port %d", r.config.Syslog.Port)
	}
}

func TestCloudReloadFailedStartRestoresPreviousConfig(t *testing.T) {
	starter := &fakeStarter{shouldFail: func(_ string, c Configuration) bool {
		return c.Syslog.Port == 9999
	}}
	set, r, first := setupReloader(t, nil, starter)

	r.apply(mustData(t, `{"sensor_type": "syslog", "syslog": {"port": 9999}}`))

	if first.closes() != 1 {
		t.Fatalf("previous adapter closed %d times, want 1", first.closes())
	}
	restored := starter.last()
	if restored == first || starter.count() != 2 {
		t.Fatalf("previous config not restarted (%d started)", starter.count())
	}
	if restored.method != "syslog" || restored.config.Syslog.Port != 1514 || restored.config.Syslog.SslCertPath != "/certs/a.pem" {
		t.Fatalf("restarted with %s %+v, want the previous config", restored.method, restored.config.Syslog)
	}
	if r.config.Syslog.Port != 1514 || r.method != "syslog" {
		t.Fatal("refused config recorded as the last config that worked")
	}
	if trackedCount(set) != 1 || r.current.client != restored {
		t.Fatal("restored adapter is not the tracked one")
	}
	assertNoStopNotification(t, set)

	// A later good config still applies.
	r.apply(mustData(t, `{"sensor_type": "syslog", "syslog": {"port": 1600}}`))
	if starter.last().config.Syslog.Port != 1600 || restored.closes() != 1 {
		t.Fatal("good config after a refused one not applied")
	}
}

func TestCloudReloadFallbackFailureStopsProcess(t *testing.T) {
	failing := false
	starter := &fakeStarter{}
	starter.shouldFail = func(string, Configuration) bool { return failing }
	set, r, _ := setupReloader(t, nil, starter)
	failing = true

	r.apply(mustData(t, `{"sensor_type": "syslog", "syslog": {"port": 1600}}`))

	waitClosed(t, set.chStopped, "stop notification")
	if trackedCount(set) != 0 {
		t.Fatal("set still holds a stopped adapter")
	}
	if got := starter.attempted(); len(got) != 3 {
		t.Fatalf("start attempts = %v, want initial, new, previous", got)
	}
	// Shutdown after that has nothing left to close.
	if err := set.closeAll(); err != nil {
		t.Fatal(err)
	}
}

func TestCloudReloadChangesAdapterType(t *testing.T) {
	starter := &fakeStarter{}
	_, r, _ := setupReloader(t, nil, starter)

	r.apply(mustData(t, `{"sensor_type": "pubsub", "pubsub": {"sub_name": "s"}}`))

	if got := starter.last().method; got != "pubsub" {
		t.Fatalf("new adapter type = %q, want pubsub", got)
	}
	if r.method != "pubsub" {
		t.Fatalf("recorded type = %q", r.method)
	}
}

func TestShutdownClosesReloadedAdapter(t *testing.T) {
	starter := &fakeStarter{}
	set, r, first := setupReloader(t, nil, starter)
	other, otherCh, _ := starter.start("stdin", Configuration{})
	set.track(other, otherCh)

	r.apply(mustData(t, `{"sensor_type": "syslog", "syslog": {"port": 1600}}`))
	reloaded := starter.last()
	if reloaded == other || reloaded == first {
		t.Fatal("no reloaded adapter")
	}

	if err := set.closeAll(); err != nil {
		t.Fatal(err)
	}
	if reloaded.closes() != 1 {
		t.Fatalf("reloaded adapter closed %d times at shutdown, want 1", reloaded.closes())
	}
	if other.(*fakeAdapter).closes() != 1 {
		t.Fatal("other adapter not closed at shutdown")
	}
	if first.closes() != 1 {
		t.Fatalf("replaced adapter closed %d times, want 1 (by the reload only)", first.closes())
	}
	waitClosed(t, r.current.watchDone, "watch of the reloaded adapter")
	assertNoStopNotification(t, set)

	// No reload after shutdown.
	r.apply(mustData(t, `{"sensor_type": "syslog", "syslog": {"port": 1700}}`))
	if starter.last() != reloaded {
		t.Fatal("an adapter started after shutdown")
	}
}

func TestUnexpectedStopOfReloadedAdapterIsReported(t *testing.T) {
	starter := &fakeStarter{}
	set, r, _ := setupReloader(t, nil, starter)

	r.apply(mustData(t, `{"sensor_type": "syslog", "syslog": {"port": 1600}}`))
	assertNoStopNotification(t, set)

	starter.last().stop()
	waitClosed(t, set.chStopped, "stop notification")
}

func TestShutdownWaitsForReloadInProgress(t *testing.T) {
	starter := &fakeStarter{}
	set, r, _ := setupReloader(t, nil, starter)
	data := mustData(t, `{"sensor_type": "syslog", "syslog": {"port": 1600}}`)
	starter.gate = make(chan struct{})
	starter.blocked = make(chan struct{}, 1)

	applied := make(chan struct{})
	go func() {
		defer close(applied)
		r.apply(data)
	}()
	// The reload is now inside the start of the new adapter, holding the
	// swap lock, with the previous adapter already out of the set.
	waitClosed(t, starter.blocked, "reload reaching the start of the new adapter")

	closed := make(chan error, 1)
	go func() { closed <- set.closeAll() }()

	// Shutdown must not complete while the reload is in progress. A
	// negative check can only wait a bounded time: it can never fail a
	// correct implementation, only miss a broken one.
	select {
	case <-closed:
		t.Fatal("shutdown finished while a reload was in progress")
	case <-time.After(shutdownBlockedCheck):
	}
	set.mu.Lock()
	isClosing := set.closing
	set.mu.Unlock()
	if isClosing {
		t.Fatal("shutdown started closing the set while a reload was in progress")
	}

	// Let the reload finish: shutdown then closes the new adapter.
	starter.gate <- struct{}{}
	waitClosed(t, applied, "reload")
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(failAfter):
		t.Fatal("shutdown did not finish once the reload ended")
	}
	if starter.last().closes() != 1 {
		t.Fatal("adapter started by the reload in progress was not closed at shutdown")
	}
}
