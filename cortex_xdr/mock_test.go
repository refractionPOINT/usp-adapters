package usp_cortex_xdr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// This file exercises the adapter end-to-end against a mock Cortex XDR API,
// capturing the exact messages it ships.

// --- in-memory USP sink -----------------------------------------------------

type captureSink struct {
	mu       sync.Mutex
	messages []*protocol.DataMessage
}

func (s *captureSink) Ship(m *protocol.DataMessage, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = append(s.messages, m)
	return nil
}

func (s *captureSink) Drain(time.Duration) error               { return nil }
func (s *captureSink) Close() ([]*protocol.DataMessage, error) { return nil, nil }

func (s *captureSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.messages)
}

func (s *captureSink) snapshot() []*protocol.DataMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*protocol.DataMessage, len(s.messages))
	copy(out, s.messages)
	return out
}

func (s *captureSink) byType(eventType string) []*protocol.DataMessage {
	var out []*protocol.DataMessage
	for _, m := range s.snapshot() {
		if m.EventType == eventType {
			out = append(out, m)
		}
	}
	return out
}

// --- mock Cortex XDR --------------------------------------------------------

type recordedRequest struct {
	path string
	body map[string]interface{}
}

type mockCortex struct {
	keyID   string
	key     string
	keyType string

	mu       sync.Mutex
	records  map[string][]map[string]interface{} // path -> records
	requests []recordedRequest

	// failNext makes the next N requests return this status.
	failStatus int
	failNext   int32
}

func newMockCortex(keyType string) *mockCortex {
	return &mockCortex{
		keyID:   "42",
		key:     "test-api-key",
		keyType: keyType,
		records: map[string][]map[string]interface{}{},
	}
}

func (m *mockCortex) add(path string, rec map[string]interface{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records[path] = append(m.records[path], rec)
}

func (m *mockCortex) set(path string, recs []map[string]interface{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records[path] = recs
}

func (m *mockCortex) recorded() []recordedRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedRequest, len(m.requests))
	copy(out, m.requests)
	return out
}

func (m *mockCortex) authOK(r *http.Request) bool {
	if r.Header.Get("x-xdr-auth-id") != m.keyID {
		return false
	}
	if m.keyType == KeyTypeStandard {
		return r.Header.Get("Authorization") == m.key
	}
	nonce := r.Header.Get("x-xdr-nonce")
	ts := r.Header.Get("x-xdr-timestamp")
	if len(nonce) != 64 || ts == "" {
		return false
	}
	sum := sha256.Sum256([]byte(m.key + nonce + ts))
	return r.Header.Get("Authorization") == hex.EncodeToString(sum[:])
}

// replyKey and filter semantics mirror the real endpoints.
var mockEndpoints = map[string]struct{ replyKey, recordField string }{
	alertsFeed.Path:          {"alerts", "detection_timestamp"},
	incidentsFeed.Path:       {"incidents", "modification_time"},
	managementAuditFeed.Path: {"data", "AUDIT_INSERT_TIME"},
	agentAuditFeed.Path:      {"data", "TIMESTAMP"},
}

func (m *mockCortex) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	var body map[string]interface{}
	_ = json.Unmarshal(raw, &body)

	m.mu.Lock()
	m.requests = append(m.requests, recordedRequest{path: r.URL.Path, body: body})
	m.mu.Unlock()

	if atomic.LoadInt32(&m.failNext) > 0 {
		atomic.AddInt32(&m.failNext, -1)
		w.WriteHeader(m.failStatus)
		_, _ = w.Write([]byte(`{"reply":{"err_code":` + strconv.Itoa(m.failStatus) + `}}`))
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if !m.authOK(r) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"reply":{"err_code":401,"err_msg":"Public API request unauthorized"}}`))
		return
	}
	ep, ok := mockEndpoints[r.URL.Path]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	rd, _ := body["request_data"].(map[string]interface{})
	from := int(rd["search_from"].(float64))
	to := int(rd["search_to"].(float64))
	if to-from > 100 {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"reply":{"err_code":400,"err_msg":"page too large"}}`))
		return
	}
	var since float64
	if filters, ok := rd["filters"].([]interface{}); ok && len(filters) > 0 {
		f := filters[0].(map[string]interface{})
		since, _ = f["value"].(float64)
	}

	m.mu.Lock()
	var matched []map[string]interface{}
	for _, rec := range m.records[r.URL.Path] {
		if v, _ := rec[ep.recordField].(float64); v >= since {
			matched = append(matched, rec)
		}
	}
	m.mu.Unlock()
	sort.SliceStable(matched, func(i, j int) bool {
		return matched[i][ep.recordField].(float64) < matched[j][ep.recordField].(float64)
	})

	page := []map[string]interface{}{}
	if from < len(matched) {
		end := to
		if end > len(matched) {
			end = len(matched)
		}
		page = matched[from:end]
	}
	resp := map[string]interface{}{
		"reply": map[string]interface{}{
			"total_count":  len(matched),
			"result_count": len(page),
			ep.replyKey:    page,
		},
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func startMock(t *testing.T, m *mockCortex) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(m)
	t.Cleanup(s.Close)
	return s
}

func mockConfig(t *testing.T, m *mockCortex, serverURL string) CortexXDRConfig {
	return CortexXDRConfig{
		ClientOptions:  testClientOptions(t),
		BaseURL:        serverURL,
		APIKeyID:       m.keyID,
		APIKey:         m.key,
		KeyType:        m.keyType,
		PollInterval:   100 * time.Millisecond,
		RetryBaseDelay: 10 * time.Millisecond,
		MaxRetryDelay:  20 * time.Millisecond,
	}
}

func alert(id int, tsMs int64) map[string]interface{} {
	return map[string]interface{}{
		"alert_id":            strconv.Itoa(id),
		"detection_timestamp": float64(tsMs),
		"local_insert_ts":     float64(tsMs + 1500),
		"severity":            "high",
		"name":                fmt.Sprintf("Behavioral Threat %d", id),
		"events":              []interface{}{map[string]interface{}{"agent_hostname": "host-1"}},
	}
}

// --- tests ------------------------------------------------------------------

func TestMockShipsAllFeedsWithTypesAndTimes(t *testing.T) {
	for _, keyType := range []string{KeyTypeAdvanced, KeyTypeStandard} {
		t.Run(keyType, func(t *testing.T) {
			m := newMockCortex(keyType)
			now := time.Now().UnixMilli()
			m.add(alertsFeed.Path, alert(1, now-3_600_000))
			m.add(incidentsFeed.Path, map[string]interface{}{
				"incident_id": "77", "status": "new",
				"creation_time": float64(now - 7_200_000), "modification_time": float64(now - 60_000),
			})
			m.add(managementAuditFeed.Path, map[string]interface{}{
				"AUDIT_ID": float64(5), "AUDIT_INSERT_TIME": float64(now - 30_000), "AUDIT_ENTITY": "USER",
			})
			s := startMock(t, m)

			sink := &captureSink{}
			a, _, err := newCortexXDRAdapter(context.Background(), mockConfig(t, m, s.URL), sink)
			require.NoError(t, err)
			defer a.Close()

			require.Eventually(t, func() bool { return sink.count() == 3 }, 5*time.Second, 20*time.Millisecond)

			al := sink.byType(FeedAlerts)
			require.Len(t, al, 1)
			assert.Equal(t, uint64(now-3_600_000), al[0].TimestampMs, "alerts are stamped with detection_timestamp")
			assert.Equal(t, "1", al[0].JsonPayload["alert_id"])
			assert.NotNil(t, al[0].JsonPayload["events"], "payload is shipped verbatim, nested arrays included")

			inc := sink.byType(FeedIncidents)
			require.Len(t, inc, 1)
			assert.Equal(t, uint64(now-60_000), inc[0].TimestampMs, "incidents are stamped with modification_time")

			au := sink.byType(FeedManagementAudit)
			require.Len(t, au, 1)
			assert.Equal(t, uint64(now-30_000), au[0].TimestampMs)

			assert.Empty(t, sink.byType(FeedAgentAudit), "agent audit is off by default")
		})
	}
}

func TestMockRequestShape(t *testing.T) {
	m := newMockCortex(KeyTypeAdvanced)
	s := startMock(t, m)
	conf := mockConfig(t, m, s.URL)
	conf.CollectIncidents = boolPtr(false)
	conf.CollectManagementAudit = boolPtr(false)
	conf.InitialLookback = 2 * time.Hour

	before := time.Now()
	a, _, err := newCortexXDRAdapter(context.Background(), conf, &captureSink{})
	require.NoError(t, err)
	defer a.Close()

	require.Eventually(t, func() bool { return len(m.recorded()) > 0 }, 5*time.Second, 10*time.Millisecond)
	req := m.recorded()[0]
	assert.Equal(t, alertsFeed.Path, req.path)

	rd := req.body["request_data"].(map[string]interface{})
	assert.Equal(t, float64(0), rd["search_from"])
	assert.Equal(t, float64(100), rd["search_to"])
	assert.Equal(t, map[string]interface{}{"field": "creation_time", "keyword": "asc"}, rd["sort"])

	f := rd["filters"].([]interface{})[0].(map[string]interface{})
	assert.Equal(t, "creation_time", f["field"])
	assert.Equal(t, "gte", f["operator"])
	since := time.UnixMilli(int64(f["value"].(float64)))
	assert.WithinDuration(t, before.Add(-2*time.Hour-defaultOverlap), since, 5*time.Second,
		"first poll reaches back initial_lookback plus overlap")
}

func TestMockPaginatesAndNeverReships(t *testing.T) {
	m := newMockCortex(KeyTypeAdvanced)
	now := time.Now().UnixMilli()
	for i := 0; i < 250; i++ {
		m.add(alertsFeed.Path, alert(i, now-int64(250-i)*1000))
	}
	s := startMock(t, m)
	conf := mockConfig(t, m, s.URL)
	conf.CollectIncidents = boolPtr(false)
	conf.CollectManagementAudit = boolPtr(false)

	sink := &captureSink{}
	a, _, err := newCortexXDRAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	defer a.Close()

	require.Eventually(t, func() bool { return sink.count() == 250 }, 5*time.Second, 20*time.Millisecond)
	// Later polls overlap the last 5 minutes, which covers every record; the
	// deduper must keep the count at 250.
	require.Never(t, func() bool { return sink.count() != 250 }, 500*time.Millisecond, 25*time.Millisecond)

	seen := map[string]bool{}
	for _, msg := range sink.snapshot() {
		id := msg.JsonPayload["alert_id"].(string)
		assert.False(t, seen[id], "alert %s shipped twice", id)
		seen[id] = true
	}
	assert.Len(t, seen, 250)
}

func TestMockNewRecordMidRun(t *testing.T) {
	m := newMockCortex(KeyTypeAdvanced)
	now := time.Now().UnixMilli()
	m.add(alertsFeed.Path, alert(1, now-10_000))
	s := startMock(t, m)
	conf := mockConfig(t, m, s.URL)
	conf.CollectIncidents = boolPtr(false)
	conf.CollectManagementAudit = boolPtr(false)

	sink := &captureSink{}
	a, _, err := newCortexXDRAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	defer a.Close()

	require.Eventually(t, func() bool { return sink.count() == 1 }, 5*time.Second, 20*time.Millisecond)
	m.add(alertsFeed.Path, alert(2, time.Now().UnixMilli()))
	require.Eventually(t, func() bool { return sink.count() == 2 }, 5*time.Second, 20*time.Millisecond)
	require.Never(t, func() bool { return sink.count() != 2 }, 400*time.Millisecond, 25*time.Millisecond)
}

func TestMockIncidentUpdatesReship(t *testing.T) {
	m := newMockCortex(KeyTypeAdvanced)
	now := time.Now().UnixMilli()
	inc := func(status string, mod int64) map[string]interface{} {
		return map[string]interface{}{
			"incident_id": "9", "status": status,
			"creation_time": float64(now - 3_600_000), "modification_time": float64(mod),
		}
	}
	m.set(incidentsFeed.Path, []map[string]interface{}{inc("new", now-5_000)})
	s := startMock(t, m)
	conf := mockConfig(t, m, s.URL)
	conf.CollectAlerts = boolPtr(false)
	conf.CollectManagementAudit = boolPtr(false)

	sink := &captureSink{}
	a, _, err := newCortexXDRAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	defer a.Close()

	require.Eventually(t, func() bool { return sink.count() == 1 }, 5*time.Second, 20*time.Millisecond)
	// The same incident, modified: it must ship again, exactly once.
	m.set(incidentsFeed.Path, []map[string]interface{}{inc("under_investigation", time.Now().UnixMilli())})
	require.Eventually(t, func() bool { return sink.count() == 2 }, 5*time.Second, 20*time.Millisecond)
	require.Never(t, func() bool { return sink.count() != 2 }, 400*time.Millisecond, 25*time.Millisecond)

	msgs := sink.snapshot()
	assert.Equal(t, "new", msgs[0].JsonPayload["status"])
	assert.Equal(t, "under_investigation", msgs[1].JsonPayload["status"])
}

func TestMockAgentAuditDedupesByContent(t *testing.T) {
	m := newMockCortex(KeyTypeAdvanced)
	now := time.Now().UnixMilli()
	m.add(agentAuditFeed.Path, map[string]interface{}{
		"TIMESTAMP": float64(now - 1000), "ENDPOINTID": "e1", "CATEGORY": "Audit", "DESCRIPTION": "agent upgraded",
	})
	m.add(agentAuditFeed.Path, map[string]interface{}{
		"TIMESTAMP": float64(now - 1000), "ENDPOINTID": "e2", "CATEGORY": "Audit", "DESCRIPTION": "agent upgraded",
	})
	s := startMock(t, m)
	conf := mockConfig(t, m, s.URL)
	conf.CollectAlerts = boolPtr(false)
	conf.CollectIncidents = boolPtr(false)
	conf.CollectManagementAudit = boolPtr(false)
	conf.CollectAgentAudit = boolPtr(true)

	sink := &captureSink{}
	a, _, err := newCortexXDRAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	defer a.Close()

	require.Eventually(t, func() bool { return sink.count() == 2 }, 5*time.Second, 20*time.Millisecond)
	require.Never(t, func() bool { return sink.count() != 2 }, 400*time.Millisecond, 25*time.Millisecond)
	for _, msg := range sink.snapshot() {
		assert.Equal(t, FeedAgentAudit, msg.EventType)
	}
}

func TestMockRetriesTransientErrors(t *testing.T) {
	m := newMockCortex(KeyTypeAdvanced)
	m.add(alertsFeed.Path, alert(1, time.Now().UnixMilli()-1000))
	m.failStatus = http.StatusTooManyRequests
	m.failNext = 2
	s := startMock(t, m)
	conf := mockConfig(t, m, s.URL)
	conf.CollectIncidents = boolPtr(false)
	conf.CollectManagementAudit = boolPtr(false)

	sink := &captureSink{}
	a, _, err := newCortexXDRAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	defer a.Close()

	require.Eventually(t, func() bool { return sink.count() == 1 }, 5*time.Second, 20*time.Millisecond)
}

func TestMockAuthFailureWarnsAndKeepsRunning(t *testing.T) {
	m := newMockCortex(KeyTypeAdvanced)
	m.add(alertsFeed.Path, alert(1, time.Now().UnixMilli()-1000))
	s := startMock(t, m)
	conf := mockConfig(t, m, s.URL)
	conf.CollectIncidents = boolPtr(false)
	conf.CollectManagementAudit = boolPtr(false)
	conf.APIKey = "wrong-key"

	var warnings, errorsSeen int32
	conf.ClientOptions.OnWarning = func(msg string) { atomic.AddInt32(&warnings, 1); t.Logf("WRN: %s", msg) }
	conf.ClientOptions.OnError = func(err error) { atomic.AddInt32(&errorsSeen, 1); t.Logf("ERR: %v", err) }

	sink := &captureSink{}
	a, chStopped, err := newCortexXDRAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	defer a.Close()

	require.Eventually(t, func() bool { return atomic.LoadInt32(&warnings) >= 2 }, 5*time.Second, 20*time.Millisecond,
		"each failed poll should warn, and polling should continue")
	assert.Equal(t, int32(0), atomic.LoadInt32(&errorsSeen), "source-side failures must not be reported as fatal errors")
	assert.Equal(t, 0, sink.count())

	// 401 is not retried within a poll: one request per poll.
	reqs := m.recorded()
	assert.LessOrEqual(t, len(reqs), int(atomic.LoadInt32(&warnings))+1)

	select {
	case <-chStopped:
		t.Fatal("adapter stopped on an auth failure")
	default:
	}
}

func TestMockMaxPagesDrainsBacklogAcrossPolls(t *testing.T) {
	m := newMockCortex(KeyTypeAdvanced)
	now := time.Now().UnixMilli()
	for i := 0; i < 350; i++ {
		m.add(alertsFeed.Path, alert(i, now-int64(350-i)*1000))
	}
	s := startMock(t, m)
	conf := mockConfig(t, m, s.URL)
	conf.CollectIncidents = boolPtr(false)
	conf.CollectManagementAudit = boolPtr(false)
	conf.MaxPages = 1

	sink := &captureSink{}
	a, _, err := newCortexXDRAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	defer a.Close()

	// One page per poll, but the checkpoint advances, so the backlog drains.
	require.Eventually(t, func() bool { return sink.count() == 350 }, 10*time.Second, 20*time.Millisecond)
	for _, req := range m.recorded() {
		rd := req.body["request_data"].(map[string]interface{})
		assert.Equal(t, float64(0), rd["search_from"], "max_pages=1 must never request a second page")
	}
}

func TestMockCloseIsIdempotentAndStops(t *testing.T) {
	m := newMockCortex(KeyTypeAdvanced)
	s := startMock(t, m)
	a, chStopped, err := newCortexXDRAdapter(context.Background(), mockConfig(t, m, s.URL), &captureSink{})
	require.NoError(t, err)

	require.NoError(t, a.Close())
	require.NoError(t, a.Close())
	select {
	case <-chStopped:
	case <-time.After(5 * time.Second):
		t.Fatal("adapter did not signal stopped after Close")
	}
}
