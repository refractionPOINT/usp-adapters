package usp_sentinelone

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// uamDateTimeRange, uamFilter, uamVariables and uamBody mirror the exact
// request the adapter must send. They are decoded with DisallowUnknownFields,
// so any extra or misspelled key fails the test.
type uamDateTimeRange struct {
	Start          int64 `json:"start"`
	StartInclusive bool  `json:"startInclusive"`
	End            int64 `json:"end"`
	EndInclusive   bool  `json:"endInclusive"`
}

type uamFilter struct {
	FieldID       string            `json:"fieldId"`
	DateTimeRange *uamDateTimeRange `json:"dateTimeRange"`
	StringEqual   *struct {
		Value string `json:"value"`
	} `json:"stringEqual"`
}

type uamVariables struct {
	First   int         `json:"first"`
	After   *string     `json:"after"`
	Filters []uamFilter `json:"filters"`
	Sort    struct {
		By    string `json:"by"`
		Order string `json:"order"`
	} `json:"sort"`
	Scope *struct {
		ScopeIDs  []string `json:"scopeIds"`
		ScopeType string   `json:"scopeType"`
	} `json:"scope"`
}

type uamBody struct {
	OperationName string       `json:"operationName"`
	Query         string       `json:"query"`
	Variables     uamVariables `json:"variables"`
}

type uamRequest struct {
	Method      string
	Path        string
	Auth        string
	ContentType string
	Body        uamBody
}

func (r uamRequest) window() uamDateTimeRange {
	for _, f := range r.Body.Variables.Filters {
		if f.FieldID == "createdAt" && f.DateTimeRange != nil {
			return *f.DateTimeRange
		}
	}
	return uamDateTimeRange{}
}

func (r uamRequest) product() string {
	for _, f := range r.Body.Variables.Filters {
		if f.FieldID == "detectionProduct" && f.StringEqual != nil {
			return f.StringEqual.Value
		}
	}
	return ""
}

func (r uamRequest) after() string {
	if r.Body.Variables.After == nil {
		return ""
	}
	return *r.Body.Variables.After
}

// uamFake is an httptest fake of the UAM GraphQL endpoint. Every request to
// the GraphQL path is decoded strictly and recorded; respond decides the
// answer from the request and its 1-based index. REST paths answer an empty
// page so the REST feeds of the same adapter idle quietly.
type uamFake struct {
	t       *testing.T
	mu      sync.Mutex
	uam     []uamRequest
	rest    []string
	respond func(req uamRequest, n int) (int, interface{})
	server  *httptest.Server
}

func newUAMFake(t *testing.T, respond func(req uamRequest, n int) (int, interface{})) *uamFake {
	f := &uamFake{t: t, respond: respond}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != unifiedAlertsEndpoint {
			f.mu.Lock()
			f.rest = append(f.rest, r.Method+" "+r.URL.Path)
			f.mu.Unlock()
			json.NewEncoder(w).Encode(map[string]interface{}{"data": []interface{}{}})
			return
		}
		var body uamBody
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil {
			t.Errorf("undecodable UAM request body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		req := uamRequest{
			Method:      r.Method,
			Path:        r.URL.Path,
			Auth:        r.Header.Get("Authorization"),
			ContentType: r.Header.Get("Content-Type"),
			Body:        body,
		}
		f.mu.Lock()
		f.uam = append(f.uam, req)
		n := len(f.uam)
		f.mu.Unlock()
		status, resp := f.respond(req, n)
		w.WriteHeader(status)
		if s, ok := resp.(string); ok {
			w.Write([]byte(s))
			return
		}
		json.NewEncoder(w).Encode(resp)
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *uamFake) requests() []uamRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uamRequest(nil), f.uam...)
}

func (f *uamFake) restRequests() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.rest...)
}

func uamPage(nodes []map[string]interface{}, hasNext bool, endCursor string) map[string]interface{} {
	edges := []interface{}{}
	for _, n := range nodes {
		edges = append(edges, map[string]interface{}{"cursor": n["id"], "node": n})
	}
	var cursor interface{}
	if endCursor != "" {
		cursor = endCursor
	}
	return map[string]interface{}{
		"data": map[string]interface{}{
			"alerts": map[string]interface{}{
				"totalCount": len(nodes),
				"pageInfo":   map[string]interface{}{"hasNextPage": hasNext, "endCursor": cursor},
				"edges":      edges,
			},
		},
	}
}

func uamAlert(id, createdAt string) map[string]interface{} {
	return map[string]interface{}{
		"id":              id,
		"name":            "alert " + id,
		"createdAt":       createdAt,
		"detectedAt":      createdAt,
		"detectionSource": map[string]interface{}{"product": "Identity", "vendor": "SentinelOne"},
	}
}

type uamLog struct {
	mu       sync.Mutex
	errors   []string
	warnings []string
}

func (l *uamLog) errs() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.errors...)
}

func (l *uamLog) warns() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.warnings...)
}

// uamConfig is a UAM-only adapter config: REST collection is pointed at a
// single endpoint the fake answers with empty pages.
func uamConfig(f *uamFake, l *uamLog) SentinelOneConfig {
	return SentinelOneConfig{
		Domain:               f.server.URL,
		APIKey:               "test-only-token",
		URLs:                 "/web/api/v2.1/activities",
		CollectUnifiedAlerts: true,
		UnifiedAlertsDelay:   20 * time.Millisecond,
		TimeBetweenRequests:  10 * time.Millisecond,
		RetryBaseDelay:       time.Millisecond,
		MaxRetryDelay:        time.Millisecond,
		MaxRetryAttempts:     3,
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError: func(err error) {
				l.mu.Lock()
				l.errors = append(l.errors, err.Error())
				l.mu.Unlock()
			},
			OnWarning: func(msg string) {
				l.mu.Lock()
				l.warnings = append(l.warnings, msg)
				l.mu.Unlock()
			},
			DebugLog: func(string) {},
		},
	}
}

func startUAMAdapter(t *testing.T, conf SentinelOneConfig) (*SentinelOneAdapter, chan struct{}, *memorySink) {
	t.Helper()
	sink := &memorySink{}
	a, chStopped, err := newSentinelOneAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	t.Cleanup(func() { a.Close() })
	return a, chStopped, sink
}

func shippedIDs(sink *memorySink) []string {
	ids := []string{}
	for _, m := range sink.byEventType(unifiedAlertsEventType) {
		id, _ := m.JsonPayload["id"].(string)
		ids = append(ids, id)
	}
	return ids
}

func TestUnifiedAlertsRequestShape(t *testing.T) {
	const startTime = "2026-01-01T00:00:00Z"
	start, _ := time.Parse(s1TimeFormat, startTime)
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
		if n == 1 {
			return 200, uamPage([]map[string]interface{}{uamAlert("a1", "2026-01-01T00:00:05.123Z")}, false, "")
		}
		return 200, uamPage(nil, false, "")
	})
	l := &uamLog{}
	conf := uamConfig(f, l)
	conf.StartTime = startTime
	before := time.Now()
	_, _, sink := startUAMAdapter(t, conf)

	require.Eventually(t, func() bool { return len(f.requests()) >= 2 }, 5*time.Second, time.Millisecond)
	req := f.requests()[0]

	assert.Equal(t, http.MethodPost, req.Method)
	assert.Equal(t, "/web/api/v2.1/unifiedalerts/graphql", req.Path)
	assert.Equal(t, "Bearer test-only-token", req.Auth)
	assert.Equal(t, "application/json", req.ContentType)
	assert.Equal(t, "GetUnifiedAlerts", req.Body.OperationName)
	assert.Equal(t, unifiedAlertsQuery(false), req.Body.Query)
	assert.Contains(t, req.Body.Query, "query GetUnifiedAlerts($first: Int, $after: String, $filters: [FilterInput!], $sort: SortInput) {")
	assert.Contains(t, req.Body.Query, "alerts(first: $first, after: $after, filters: $filters, sort: $sort) {")
	assert.Contains(t, req.Body.Query, "pageInfo { hasNextPage endCursor }")
	assert.Contains(t, req.Body.Query, "detectionSource { product vendor }")
	assert.NotContains(t, req.Body.Query, "scope: $scope", "an unscoped adapter must not send a scope argument")

	v := req.Body.Variables
	assert.Equal(t, 1000, v.First)
	assert.Nil(t, v.After, "the first page of a window has no cursor")
	assert.Nil(t, v.Scope)
	assert.Equal(t, "createdAt", v.Sort.By)
	assert.Equal(t, "ASC", v.Sort.Order)
	require.Len(t, v.Filters, 1, "no product filter unless configured")
	assert.Equal(t, "createdAt", v.Filters[0].FieldID)
	assert.Nil(t, v.Filters[0].StringEqual)
	w := *v.Filters[0].DateTimeRange
	assert.Equal(t, start.UnixMilli(), w.Start, "the first window starts at start_time, in epoch ms")
	assert.True(t, w.StartInclusive)
	assert.True(t, w.EndInclusive)
	assert.GreaterOrEqual(t, w.End, before.Add(-conf.UnifiedAlertsDelay).UnixMilli())
	assert.LessOrEqual(t, w.End, time.Now().Add(-conf.UnifiedAlertsDelay).UnixMilli(), "the window ends delay behind now")

	msgs := sink.byEventType(unifiedAlertsEventType)
	require.Len(t, msgs, 1)
	assert.Equal(t, "a1", msgs[0].JsonPayload["id"])
	assert.Equal(t, "Identity", msgs[0].JsonPayload["detectionSource"].(map[string]interface{})["product"])
	detected, _ := time.Parse(time.RFC3339Nano, "2026-01-01T00:00:05.123Z")
	assert.Equal(t, uint64(detected.UnixMilli()), msgs[0].TimestampMs, "events are stamped with detectedAt")
	assert.Empty(t, sink.byEventType("alerts"), "unified alerts never reuse the REST alerts event type")
}

func TestUnifiedAlertsDefaultFirstWindow(t *testing.T) {
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) { return 200, uamPage(nil, false, "") })
	conf := uamConfig(f, &uamLog{})
	conf.UnifiedAlertsDelay = time.Minute
	before := time.Now()
	startUAMAdapter(t, conf)
	require.Eventually(t, func() bool { return len(f.requests()) >= 1 }, 5*time.Second, time.Millisecond)
	w := f.requests()[0].window()
	// Without start_time the first window is the 15s before now - delay.
	assert.Equal(t, int64(15000), w.End-w.Start)
	assert.GreaterOrEqual(t, w.End, before.Add(-time.Minute).UnixMilli())
}

func TestUnifiedAlertsPaginatesWithinOneWindow(t *testing.T) {
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
		switch req.after() {
		case "":
			if n == 1 {
				return 200, uamPage([]map[string]interface{}{uamAlert("p1a", "2026-01-01T00:00:01Z"), uamAlert("p1b", "2026-01-01T00:00:02Z")}, true, "cursor-1")
			}
			return 200, uamPage(nil, false, "")
		case "cursor-1":
			return 200, uamPage([]map[string]interface{}{uamAlert("p2a", "2026-01-01T00:00:03Z")}, true, "cursor-2")
		case "cursor-2":
			return 200, uamPage([]map[string]interface{}{uamAlert("p3a", "2026-01-01T00:00:04Z")}, false, "cursor-2")
		}
		t.Errorf("unexpected cursor %q", req.after())
		return 400, "bad cursor"
	})
	conf := uamConfig(f, &uamLog{})
	conf.StartTime = "2026-01-01T00:00:00Z"
	_, _, sink := startUAMAdapter(t, conf)

	require.Eventually(t, func() bool { return len(f.requests()) >= 4 }, 5*time.Second, time.Millisecond)
	reqs := f.requests()
	assert.Equal(t, []string{"", "cursor-1", "cursor-2"}, []string{reqs[0].after(), reqs[1].after(), reqs[2].after()})
	assert.Equal(t, reqs[0].window(), reqs[1].window(), "continuation pages keep the window")
	assert.Equal(t, reqs[0].window(), reqs[2].window(), "continuation pages keep the window")
	assert.Equal(t, "", reqs[3].after(), "a new window starts without a cursor")
	assert.Equal(t, reqs[2].window().End+1, reqs[3].window().Start, "the next window starts right after the last one")
	assert.Equal(t, []string{"p1a", "p1b", "p2a", "p3a"}, shippedIDs(sink))
}

// TestUnifiedAlertsIncrementalNoDuplicates runs the adapter against a fake
// store that filters alerts by the requested createdAt window, the way UAM
// does, while alerts keep arriving. Every alert must ship exactly once and
// the windows must tile time with no gap or overlap.
func TestUnifiedAlertsIncrementalNoDuplicates(t *testing.T) {
	type stored struct {
		id string
		ms int64
	}
	var storeMu sync.Mutex
	store := []stored{}
	// The creation time is read under the store lock, as a real store would
	// stamp it on insert: a query can never see a window that covers an
	// alert's createdAt before the alert exists.
	add := func(id string, age time.Duration) {
		storeMu.Lock()
		store = append(store, stored{id, time.Now().Add(-age).UnixMilli()})
		storeMu.Unlock()
	}
	const pageSize = 2
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
		w := req.window()
		storeMu.Lock()
		defer storeMu.Unlock()
		matched := []map[string]interface{}{}
		for _, s := range store {
			if s.ms >= w.Start && s.ms <= w.End {
				matched = append(matched, uamAlert(s.id, time.UnixMilli(s.ms).UTC().Format(time.RFC3339Nano)))
			}
		}
		offset := 0
		if a := req.after(); a != "" {
			fmt.Sscanf(a, "offset-%d", &offset)
		}
		end := offset + pageSize
		if end > len(matched) {
			end = len(matched)
		}
		hasNext := end < len(matched)
		return 200, uamPage(matched[offset:end], hasNext, fmt.Sprintf("offset-%d", end))
	})
	conf := uamConfig(f, &uamLog{})
	conf.StartTime = time.Now().Add(-time.Hour).UTC().Format(s1TimeFormat)
	// Alerts already there before the adapter starts, including more than one page.
	for i := 0; i < 5; i++ {
		add(fmt.Sprintf("old-%d", i), time.Duration(30+i)*time.Minute)
	}
	_, _, sink := startUAMAdapter(t, conf)

	want := []string{}
	for i := 0; i < 5; i++ {
		want = append(want, fmt.Sprintf("old-%d", i))
	}
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("new-%d", i)
		add(id, 0)
		want = append(want, id)
		time.Sleep(7 * time.Millisecond)
	}
	require.Eventually(t, func() bool { return len(shippedIDs(sink)) >= len(want) }, 5*time.Second, time.Millisecond)
	// Let several more empty windows go by: nothing may ship again.
	n := len(f.requests())
	require.Eventually(t, func() bool { return len(f.requests()) >= n+5 }, 5*time.Second, time.Millisecond)

	assert.ElementsMatch(t, want, shippedIDs(sink), "every alert ships exactly once")
	var prevEnd int64
	for _, r := range f.requests() {
		if r.after() != "" {
			continue
		}
		w := r.window()
		if prevEnd != 0 {
			assert.Equal(t, prevEnd+1, w.Start, "windows must be contiguous and non-overlapping")
		}
		prevEnd = w.End
	}
}

func TestUnifiedAlertsEmptyResults(t *testing.T) {
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) { return 200, uamPage(nil, false, "") })
	l := &uamLog{}
	_, chStopped, sink := startUAMAdapter(t, uamConfig(f, l))
	require.Eventually(t, func() bool { return len(f.requests()) >= 3 }, 5*time.Second, time.Millisecond)
	select {
	case <-chStopped:
		t.Fatal("empty results must not stop the adapter")
	default:
	}
	assert.Empty(t, sink.byEventType(unifiedAlertsEventType))
	assert.Empty(t, l.errs())
	reqs := f.requests()
	assert.Equal(t, reqs[0].window().End+1, reqs[1].window().Start, "an empty window still advances")
}

// TestUnifiedAlertsGraphQLErrorsWithoutDataAreRetried: a 200 carrying only
// GraphQL errors is reported and retried with the identical request, never
// stopping the adapter (and so never the REST feeds next to it); once the
// API answers again the same window is collected.
func TestUnifiedAlertsGraphQLErrorsWithoutDataAreRetried(t *testing.T) {
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
		if n <= 4 {
			return 200, map[string]interface{}{
				"data":   nil,
				"errors": []interface{}{map[string]interface{}{"message": "Exception while fetching data (/alerts)"}},
			}
		}
		if n == 5 {
			return 200, uamPage([]map[string]interface{}{uamAlert("recovered", "2026-01-01T00:00:01Z")}, false, "")
		}
		return 200, uamPage(nil, false, "")
	})
	l := &uamLog{}
	conf := uamConfig(f, l)
	conf.MaxRetryAttempts = 2
	conf.StartTime = "2026-01-01T00:00:00Z"
	_, chStopped, sink := startUAMAdapter(t, conf)

	require.Eventually(t, func() bool { return len(shippedIDs(sink)) == 1 }, 5*time.Second, time.Millisecond)
	select {
	case <-chStopped:
		t.Fatal("GraphQL errors must not stop the adapter")
	default:
	}
	reqs := f.requests()
	for _, r := range reqs[1:5] {
		assert.Equal(t, reqs[0].window().Start, r.window().Start, "the failed window is retried from the same start")
		assert.Equal(t, "", r.after())
	}
	assert.Contains(t, strings.Join(l.errs(), "\n"), "Exception while fetching data")
	assert.Contains(t, strings.Join(l.errs(), "\n"), "failed after 2 attempts")
	assert.NotEmpty(t, f.restRequests(), "the REST feed keeps polling")
}

func TestUnifiedAlertsGraphQLPartialErrorsShipAndWarn(t *testing.T) {
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
		if n > 1 {
			return 200, uamPage(nil, false, "")
		}
		resp := uamPage([]map[string]interface{}{uamAlert("partial", "2026-01-01T00:00:01Z")}, false, "")
		resp["errors"] = []interface{}{map[string]interface{}{"message": "could not resolve assignee"}}
		return 200, resp
	})
	l := &uamLog{}
	_, chStopped, sink := startUAMAdapter(t, uamConfig(f, l))
	require.Eventually(t, func() bool { return len(f.requests()) >= 2 }, 5*time.Second, time.Millisecond)
	select {
	case <-chStopped:
		t.Fatal("a partial result must not stop the adapter")
	default:
	}
	assert.Equal(t, []string{"partial"}, shippedIDs(sink))
	assert.Contains(t, strings.Join(l.warns(), "\n"), "could not resolve assignee")
}

func TestUnifiedAlertsPermanentHTTPErrorsStopAdapter(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
				return status, `{"errors":[{"code":4030010,"detail":"denied"}]}`
			})
			l := &uamLog{}
			a, chStopped, _ := startUAMAdapter(t, uamConfig(f, l))
			select {
			case <-chStopped:
			case <-time.After(5 * time.Second):
				t.Fatalf("HTTP %d must stop the adapter", status)
			}
			assert.Len(t, f.requests(), 1, "permanent errors are not retried")
			assert.True(t, a.doStop.IsSet())
			assert.Contains(t, strings.Join(l.errs(), "\n"), fmt.Sprintf("unexpected status code %d", status))
		})
	}
}

func TestUnifiedAlertsTransientHTTPErrorsAreRetried(t *testing.T) {
	for _, status := range []int{429, 500, 502, 503, 504} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
				if n <= 2 {
					return status, "try later"
				}
				if n == 3 {
					return 200, uamPage([]map[string]interface{}{uamAlert("after-retry", "2026-01-01T00:00:01Z")}, false, "")
				}
				return 200, uamPage(nil, false, "")
			})
			l := &uamLog{}
			_, chStopped, sink := startUAMAdapter(t, uamConfig(f, l))
			require.Eventually(t, func() bool { return len(shippedIDs(sink)) == 1 }, 5*time.Second, time.Millisecond)
			select {
			case <-chStopped:
				t.Fatalf("HTTP %d must be retried, not stop the adapter", status)
			default:
			}
			reqs := f.requests()
			assert.Equal(t, reqs[0].Body, reqs[2].Body, "a retry resends the identical request")
			assert.Len(t, l.warns(), 2, "each retried attempt is reported as a warning")
		})
	}
}

// TestUnifiedAlertsExhaustedRetriesKeepWindowAndCursor makes the second page
// fail past the retry budget: the next interval must resume that page with
// the same window and cursor, and the first page must not ship again.
func TestUnifiedAlertsExhaustedRetriesKeepWindowAndCursor(t *testing.T) {
	var mu sync.Mutex
	failures := 0
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
		switch req.after() {
		case "":
			if n == 1 {
				return 200, uamPage([]map[string]interface{}{uamAlert("first", "2026-01-01T00:00:01Z")}, true, "tail")
			}
			return 200, uamPage(nil, false, "")
		case "tail":
			mu.Lock()
			defer mu.Unlock()
			if failures < 3 {
				failures++
				return 503, "unavailable"
			}
			return 200, uamPage([]map[string]interface{}{uamAlert("tail", "2026-01-01T00:00:02Z")}, false, "")
		}
		return 400, "unexpected"
	})
	l := &uamLog{}
	conf := uamConfig(f, l)
	conf.MaxRetryAttempts = 2
	conf.StartTime = "2026-01-01T00:00:00Z"
	_, _, sink := startUAMAdapter(t, conf)

	require.Eventually(t, func() bool { return len(shippedIDs(sink)) == 2 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, []string{"first", "tail"}, shippedIDs(sink))
	reqs := f.requests()
	require.GreaterOrEqual(t, len(reqs), 5)
	for _, r := range reqs[1:5] {
		assert.Equal(t, "tail", r.after())
		assert.Equal(t, reqs[0].window(), r.window(), "the failed page is retried with its original window")
	}
	assert.Contains(t, strings.Join(l.errs(), "\n"), "failed after 2 attempts")
}

func TestUnifiedAlertsScoping(t *testing.T) {
	cases := []struct {
		name      string
		sites     string
		accounts  string
		wantType  string
		wantScope []string
	}{
		{"sites", " 111, 222 ", "", "SITE", []string{"111", "222"}},
		{"accounts", "", "333,444", "ACCOUNT", []string{"333", "444"}},
		{"both_prefers_sites", "111", "333", "SITE", []string{"111"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) { return 200, uamPage(nil, false, "") })
			conf := uamConfig(f, &uamLog{})
			conf.SiteIDs = tc.sites
			conf.AccountIDs = tc.accounts
			startUAMAdapter(t, conf)
			require.Eventually(t, func() bool { return len(f.requests()) >= 1 }, 5*time.Second, time.Millisecond)
			req := f.requests()[0]
			require.NotNil(t, req.Body.Variables.Scope)
			assert.Equal(t, tc.wantType, req.Body.Variables.Scope.ScopeType)
			assert.Equal(t, tc.wantScope, req.Body.Variables.Scope.ScopeIDs)
			assert.Equal(t, unifiedAlertsQuery(true), req.Body.Query)
			assert.Contains(t, req.Body.Query, "$sort: SortInput, $scope: ScopeSelectorInput) {")
			assert.Contains(t, req.Body.Query, "sort: $sort, scope: $scope) {")
		})
	}
}

func TestUnifiedAlertsProductFilter(t *testing.T) {
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
		if req.product() == "Identity" && req.window().Start == mustMs(t, "2026-01-01T00:00:00Z") {
			return 200, uamPage([]map[string]interface{}{uamAlert("id-1", "2026-01-01T00:00:01Z")}, false, "")
		}
		return 200, uamPage(nil, false, "")
	})
	conf := uamConfig(f, &uamLog{})
	conf.StartTime = "2026-01-01T00:00:00Z"
	conf.UnifiedAlertsProducts = " Identity, EDR ,Identity,"
	require.NoError(t, validated(conf))
	_, _, sink := startUAMAdapter(t, conf)

	require.Eventually(t, func() bool {
		seen := map[string]int{}
		for _, r := range f.requests() {
			seen[r.product()]++
		}
		return seen["Identity"] >= 2 && seen["EDR"] >= 2
	}, 5*time.Second, time.Millisecond)

	firstWindows := map[string]int{}
	for _, r := range f.requests() {
		p := r.product()
		require.NotEqual(t, "", p, "a product-filtered adapter never sends an unfiltered query")
		require.Len(t, r.Body.Variables.Filters, 2)
		assert.Equal(t, "detectionProduct", r.Body.Variables.Filters[1].FieldID)
		if r.window().Start == mustMs(t, "2026-01-01T00:00:00Z") {
			firstWindows[p]++
		}
	}
	assert.Equal(t, map[string]int{"Identity": 1, "EDR": 1}, firstWindows, "one poller per distinct product")
	assert.Equal(t, []string{"id-1"}, shippedIDs(sink))
}

// validated runs the full Validate() on a copy of c with the USP client
// options a real deployment carries, so only the adapter's own checks decide.
func validated(c SentinelOneConfig) error {
	c.ClientOptions.Identity = uspclient.Identity{Oid: "00000000-0000-0000-0000-000000000000", InstallationKey: "test-only"}
	c.ClientOptions.Platform = "json"
	return c.Validate()
}

func mustMs(t *testing.T, s string) int64 {
	ts, err := time.Parse(s1TimeFormat, s)
	require.NoError(t, err)
	return ts.UnixMilli()
}

// TestUnifiedAlertsOffByDefault guards back-compat: an existing config, with
// no unified alerts option, must never call the UAM endpoint.
func TestUnifiedAlertsOffByDefault(t *testing.T) {
	f := newUAMFake(t, func(req uamRequest, n int) (int, interface{}) {
		t.Errorf("default config must not query UAM")
		return 500, ""
	})
	conf := uamConfig(f, &uamLog{})
	conf.CollectUnifiedAlerts = false
	conf.URLs = ""
	startUAMAdapter(t, conf)
	require.Eventually(t, func() bool { return len(f.restRequests()) >= 6 }, 5*time.Second, time.Millisecond)
	assert.Empty(t, f.requests())
	paths := map[string]bool{}
	for _, r := range f.restRequests() {
		paths[r] = true
	}
	assert.Equal(t, map[string]bool{
		"GET /web/api/v2.1/activities":             true,
		"GET /web/api/v2.1/cloud-detection/alerts": true,
		"GET /web/api/v2.1/threats":                true,
	}, paths)
}

func TestUnifiedAlertsConfigValidation(t *testing.T) {
	base := SentinelOneConfig{Domain: "example.sentinelone.net", APIKey: "k"}

	c := base
	c.UnifiedAlertsProducts = "Identity"
	assert.EqualError(t, validated(c), "unified_alerts_products requires collect_unified_alerts")

	c = base
	c.CollectUnifiedAlerts = true
	c.UnifiedAlertsDelay = -time.Second
	assert.EqualError(t, validated(c), "unified_alerts_delay must not be negative")

	c = base
	c.CollectUnifiedAlerts = true
	c.UnifiedAlertsProducts = "Identity"
	assert.NoError(t, validated(c))

	// The option names are the documented config keys, and a cloud-hosted
	// config is decoded strictly: decode one with unknown fields disallowed.
	raw := `{"domain":"example.sentinelone.net","api_key":"k","collect_unified_alerts":true,"unified_alerts_products":"Identity","unified_alerts_delay":120000000000}`
	var decoded SentinelOneConfig
	dec := json.NewDecoder(bytes.NewReader([]byte(raw)))
	dec.DisallowUnknownFields()
	require.NoError(t, dec.Decode(&decoded))
	assert.True(t, decoded.CollectUnifiedAlerts)
	assert.Equal(t, "Identity", decoded.UnifiedAlertsProducts)
	assert.Equal(t, 2*time.Minute, decoded.UnifiedAlertsDelay)
}

func TestUnifiedAlertsDefaultDelay(t *testing.T) {
	c := SentinelOneConfig{Domain: "example.sentinelone.net", APIKey: "k", CollectUnifiedAlerts: true}
	c.applyDefaults()
	assert.Equal(t, 5*time.Minute, c.UnifiedAlertsDelay)
}
