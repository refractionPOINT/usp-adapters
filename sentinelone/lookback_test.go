package usp_sentinelone

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/internal/lookbacktest"
	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/require"
)

const testLookback = 30 * time.Minute

// testMarkers remembers keys forever, unless it is down: then it finds and
// records nothing, as a filter whose store cannot be reached.
type testMarkers struct {
	mu   sync.Mutex
	keys map[string]bool
	down bool
}

func (m *testMarkers) CheckMany(keys []utils.DedupeKey) []bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]bool, len(keys))
	for i, k := range keys {
		out[i] = !m.down && m.keys[k.Key]
	}
	return out
}

func (m *testMarkers) AddMany(keys []utils.DedupeKey) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range keys {
		if !m.down {
			m.keys[k.Key] = true
		}
	}
}

func (m *testMarkers) Check(key string) bool {
	return m.CheckMany([]utils.DedupeKey{{Key: key}})[0]
}

func (m *testMarkers) CheckAndAdd(key string) bool {
	defer m.AddMany([]utils.DedupeKey{{Key: key}})
	return m.Check(key)
}

func (m *testMarkers) Close() {}

func (m *testMarkers) setDown(down bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.down = down
}

func (m *testMarkers) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.keys)
}

func newTestLookback() (*utils.LookbackConfig, *testMarkers) {
	m := &testMarkers{keys: map[string]bool{}}
	return &utils.LookbackConfig{Window: testLookback, Deduper: m, Namespace: "test"}, m
}

// ackingSink acknowledges every record at once.
type ackingSink struct{ memorySink }

func (s *ackingSink) ShipWithReceipt(m *protocol.DataMessage, d time.Duration) (uspclient.AdmissionReceipt, error) {
	return uspclient.AdmissionReceipt{}, s.Ship(m, d)
}

func (s *ackingSink) ObserveReceipt(uspclient.AdmissionReceipt) uspclient.ReceiptObservation {
	return uspclient.ReceiptObservation{Lifetime: uspclient.ReceiptLive, Frame: uspclient.ReceiptAcknowledged}
}

func quietOptions(t *testing.T) uspclient.ClientOptions {
	return uspclient.ClientOptions{
		OnWarning: func(string) {},
		DebugLog:  func(string) {},
		OnError:   func(err error) { t.Errorf("OnError: %v", err) },
	}
}

// restartOnce runs an adapter, stops it right before a poll, starts it again
// after a gap and returns how often each record of the feed was shipped.
// between runs while no adapter does.
func restartOnce(t *testing.T, conf SentinelOneConfig, eventType string, between func()) (shipped map[string]int, want []time.Time) {
	v := &outageVendor{created: time.Now().UTC()}
	realTransport := http.DefaultTransport
	http.DefaultTransport = v
	defer func() { http.DefaultTransport = realTransport }()

	conf.Domain = "example.sentinelone.net"
	conf.APIKey = "test-only"
	conf.TimeBetweenRequests = outagePollInterval
	conf.ClientOptions = quietOptions(t)

	sink := &ackingSink{}
	start := func() *SentinelOneAdapter {
		a, _, err := newSentinelOneAdapter(context.Background(), conf, sink)
		require.NoError(t, err)
		return a
	}
	a := start()
	time.Sleep(3*outagePollInterval - time.Second)
	require.NoError(t, a.Close())
	between()
	time.Sleep(5 * time.Minute)
	a = start()
	want = v.records()
	time.Sleep(2*outagePollInterval + time.Minute)
	require.NoError(t, a.Close())
	time.Sleep(outagePollInterval) // See runOutageTest.

	shipped = map[string]int{}
	for _, m := range sink.byEventType(eventType) {
		id, _ := m.JsonPayload["id"].(string)
		shipped[id]++
	}
	return shipped, want
}

var lookbackFeeds = []struct {
	eventType string
	conf      SentinelOneConfig
}{
	{"activities", SentinelOneConfig{URLs: activitiesPath}},
	{"alerts", SentinelOneConfig{URLs: alertsPath}},
	{"threats", SentinelOneConfig{URLs: threatsPath}},
	{unifiedAlertsEventType, SentinelOneConfig{URLs: activitiesPath, CollectUnifiedAlerts: true}},
}

// The records of the interval before a restart and of the restart itself are
// collected, and none twice.
func TestLookbackRestartLosesNoRecords(t *testing.T) {
	for _, f := range lookbackFeeds {
		t.Run(f.eventType, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f.conf.Lookback, _ = newTestLookback()
				shipped, want := restartOnce(t, f.conf, f.eventType, func() {})
				for _, ts := range want {
					require.Equal(t, 1, shipped[ts.Format(s1TimeFormat)], "record of %v", ts)
				}
			})
		})
	}
}

// When the filter is down after the restart the window is delivered again, and
// still no record is dropped.
func TestLookbackFilterOutageRepeats(t *testing.T) {
	for _, f := range lookbackFeeds {
		t.Run(f.eventType, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				lookback, markers := newTestLookback()
				f.conf.Lookback = lookback
				shipped, want := restartOnce(t, f.conf, f.eventType, func() { markers.setDown(true) })
				repeated := 0
				for _, ts := range want {
					n := shipped[ts.Format(s1TimeFormat)]
					require.NotZero(t, n, "record of %v", ts)
					if n > 1 {
						repeated++
					}
				}
				require.NotZero(t, repeated)
			})
		})
	}
}

// Without a lookback a start still reads from now, with the API's page size.
func TestNoLookbackRequestsUnchanged(t *testing.T) {
	requests := make(chan url.Values, 100)
	vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.URL.Query()
		fmt.Fprint(w, `{"data": []}`)
	}))
	defer vendor.Close()
	a, _, err := newSentinelOneAdapter(context.Background(), SentinelOneConfig{
		Domain: vendor.URL, APIKey: "test-only", URLs: activitiesPath, TimeBetweenRequests: time.Hour, ClientOptions: quietOptions(t),
	}, &memorySink{})
	require.NoError(t, err)
	defer a.Close()
	q := <-requests
	start, err := time.Parse(s1TimeFormat, q.Get("createdAt__gte"))
	require.NoError(t, err)
	require.WithinDuration(t, time.Now().Add(-15*time.Second), start, 5*time.Second)
	require.False(t, q.Has("limit"))
}

// listVendor answers every request with the same records.
type listVendor struct {
	mu      sync.Mutex
	records []map[string]interface{}
}

func (v *listVendor) set(records ...map[string]interface{}) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.records = records
}

func (v *listVendor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	v.mu.Lock()
	defer v.mu.Unlock()
	data := v.records
	if r.URL.Query().Has("createdAt__gt") {
		data = nil // Only the first read of an instance finds them.
	}
	json.NewEncoder(w).Encode(map[string]interface{}{"data": data})
}

// Records that share their creation time are told apart, also when some were
// delivered before the restart. Runs on the real client, so the receipts are
// the ones production relies on.
func TestLookbackSameTimestamp(t *testing.T) {
	stamp := time.Now().UTC().Add(-time.Minute).Format(s1TimeFormat)
	activity := func(id string) map[string]interface{} {
		return map[string]interface{}{"id": id, "createdAt": stamp}
	}
	alert := func(id string) map[string]interface{} {
		return map[string]interface{}{
			"alertInfo": map[string]interface{}{"alertId": id, "createdAt": stamp},
			"ruleInfo":  map[string]interface{}{"id": "the same rule"},
		}
	}
	noID := func(name string) map[string]interface{} {
		return map[string]interface{}{"name": name, "id": 1234567890123456789, "threatInfo": map[string]interface{}{"createdAt": stamp}}
	}
	for name, record := range map[string]func(string) map[string]interface{}{"activity": activity, "alert": alert, "no id": noID} {
		t.Run(name, func(t *testing.T) {
			api := &listVendor{}
			vendor := httptest.NewServer(api)
			defer vendor.Close()
			lookback, markers := newTestLookback()
			run := func(want int) []*protocol.DataMessage {
				client, received := lookbacktest.Client(t, nil)
				before := markers.count()
				a, _, err := newSentinelOneAdapter(context.Background(), SentinelOneConfig{
					Domain: vendor.URL, APIKey: "test-only", URLs: activitiesPath, TimeBetweenRequests: time.Hour, ClientOptions: quietOptions(t), Lookback: lookback,
				}, client)
				require.NoError(t, err)
				var out []*protocol.DataMessage
				for len(out) < want {
					out = append(out, lookbacktest.Receive(t, received))
				}
				require.Eventually(t, func() bool { return markers.count() == before+want }, 5*time.Second, time.Millisecond)
				require.NoError(t, a.Close())
				require.Empty(t, received)
				return out
			}
			api.set(record("one"), record("two"))
			run(2)
			api.set(record("one"), record("three"), record("two"), record("four"))
			require.Len(t, run(2), 2)
		})
	}
}

// A record that was sent but not acknowledged when the adapter died is not
// remembered, so the next one sends it again.
func TestLookbackCrashBeforeReceipt(t *testing.T) {
	api := &listVendor{}
	api.set(map[string]interface{}{"id": "one", "createdAt": time.Now().UTC().Format(s1TimeFormat)})
	vendor := httptest.NewServer(api)
	defer vendor.Close()
	lookback, markers := newTestLookback()
	conf := SentinelOneConfig{
		Domain: vendor.URL, APIKey: "test-only", URLs: activitiesPath, TimeBetweenRequests: time.Hour, ClientOptions: quietOptions(t), Lookback: lookback,
	}

	neverAcks := make(chan struct{})
	client, received := lookbacktest.Client(t, neverAcks)
	ctx, crash := context.WithCancel(context.Background())
	_, stopped, err := newSentinelOneAdapter(ctx, conf, client)
	require.NoError(t, err)
	lookbacktest.Receive(t, received)
	crash()
	<-stopped
	require.Zero(t, markers.count())

	client, received = lookbacktest.Client(t, nil)
	a, _, err := newSentinelOneAdapter(context.Background(), conf, client)
	require.NoError(t, err)
	require.Equal(t, "one", lookbacktest.Receive(t, received).JsonPayload["id"])
	require.Eventually(t, func() bool { return markers.count() == 1 }, 5*time.Second, time.Millisecond)
	require.NoError(t, a.Close())
}

// pendingSink accepts records and never acknowledges them.
type pendingSink struct{ ackingSink }

func (s *pendingSink) ObserveReceipt(uspclient.AdmissionReceipt) uspclient.ReceiptObservation {
	return uspclient.ReceiptObservation{Lifetime: uspclient.ReceiptLive, Frame: uspclient.ReceiptRetained}
}

// Closing does not hang on acknowledgements that never come.
func TestLookbackCloseIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		realTransport := http.DefaultTransport
		http.DefaultTransport = &outageVendor{created: time.Now().UTC()}
		defer func() { http.DefaultTransport = realTransport }()
		lookback, markers := newTestLookback()
		sink := &pendingSink{}
		a, _, err := newSentinelOneAdapter(context.Background(), SentinelOneConfig{
			Domain: "example.sentinelone.net", APIKey: "test-only", URLs: activitiesPath, ClientOptions: quietOptions(t), Lookback: lookback,
		}, sink)
		require.NoError(t, err)
		time.Sleep(time.Second)
		began := time.Now()
		require.NoError(t, a.Close())
		require.LessOrEqual(t, time.Since(began), 11*time.Second)
		require.NotEmpty(t, sink.byEventType("activities"))
		require.Zero(t, markers.count())
	})
}
