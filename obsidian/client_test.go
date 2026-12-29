package usp_obsidian

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testToken = "test-obsidian-token"

// startAdapter runs an adapter against the mock with fast test timings.
func startAdapter(t *testing.T, mock *mockObsidian, mutate func(*ObsidianConfig)) (*ObsidianAdapter, *captureSink, chan struct{}) {
	t.Helper()
	server := httptest.NewServer(mock.handler(t))
	t.Cleanup(server.Close)

	conf := ObsidianConfig{
		ClientOptions:   testClientOptions(t),
		Token:           testToken,
		URL:             server.URL,
		PollInterval:    50 * time.Millisecond,
		InitialLookback: time.Hour,
		SettleDelay:     time.Millisecond,
		RetryBaseDelay:  10 * time.Millisecond,
		MaxRetryDelay:   20 * time.Millisecond,
	}
	if mutate != nil {
		mutate(&conf)
	}
	sink := &captureSink{}
	a, chStopped, err := newObsidianAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close() })
	return a, sink, chStopped
}

func waitForCount(t *testing.T, sink *captureSink, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return sink.count() >= n }, 10*time.Second, 10*time.Millisecond,
		"expected %d shipped events, got %d", n, sink.count())
}

func canonicalJSON(t *testing.T, v interface{}) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

func shippedIDs(sink *captureSink) map[string]int {
	out := map[string]int{}
	for _, m := range sink.snapshot() {
		out[utils.Dict(m.JsonPayload).FindOneString("id")]++
	}
	return out
}

func TestShipsAllEventsVerbatim(t *testing.T) {
	now := time.Now()
	mock := newMockObsidian(testToken)
	want := map[string]utils.Dict{}
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("evt-%d", i)
		ev := realisticEvent(id, now.Add(-time.Duration(30-i)*time.Minute), now.Add(-time.Duration(20-i)*time.Minute))
		want[id] = ev
		mock.add(ev)
	}

	_, sink, _ := startAdapter(t, mock, nil)
	waitForCount(t, sink, 5)

	for _, m := range sink.snapshot() {
		payload := utils.Dict(m.JsonPayload)
		id := payload.FindOneString("id")
		src, ok := want[id]
		require.True(t, ok, "unexpected event %q", id)

		assert.Equal(t, "obsidian_event", m.EventType)
		dt, err := time.Parse(time.RFC3339Nano, src["datetime"].(string))
		require.NoError(t, err)
		assert.Equal(t, uint64(dt.UnixMilli()), m.TimestampMs, "timestamp comes from datetime")
		assert.JSONEq(t, canonicalJSON(t, src), canonicalJSON(t, m.JsonPayload), "payload is shipped verbatim")
	}
	// The large integer inside rawEvent keeps full precision.
	first := utils.Dict(sink.snapshot()[0].JsonPayload)
	assert.Contains(t, canonicalJSON(t, first), `"RequestId":9007199254740993`)
}

func TestRepollDoesNotReship(t *testing.T) {
	now := time.Now()
	mock := newMockObsidian(testToken)
	for i := 0; i < 3; i++ {
		mock.add(realisticEvent(fmt.Sprintf("evt-%d", i), now.Add(-10*time.Minute), now.Add(-5*time.Minute)))
	}

	_, sink, _ := startAdapter(t, mock, nil)
	waitForCount(t, sink, 3)

	// Let several more polls run.
	require.Eventually(t, func() bool { return len(mock.requestLog()) >= 6 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 3, sink.count())
	for id, n := range shippedIDs(sink) {
		assert.Equal(t, 1, n, "event %s shipped more than once", id)
	}
}

// Obsidian can serve an event again with enriched fields under the same id and
// processedTime (seen live: an actor's entitySubType filled in later). When the
// adapter restarts its window at the 1000-result cap, the inclusive lower bound
// re-reads the boundary event; the enriched copy must not ship a second time.
func TestReReadEnrichedEventShipsOnce(t *testing.T) {
	const total = 1500
	now := time.Now()
	base := now.Add(-50 * time.Minute)
	mock := newMockObsidian(testToken)
	mock.enrichRereads = true
	for i := 0; i < total; i++ {
		mock.add(realisticEvent(fmt.Sprintf("evt-%04d", i), base, base.Add(time.Duration(i)*time.Second)))
	}

	_, sink, _ := startAdapter(t, mock, func(c *ObsidianConfig) { c.PageSize = 250 })
	waitForCount(t, sink, total)
	nRequests := len(mock.requestLog())
	require.Eventually(t, func() bool { return len(mock.requestLog()) >= nRequests+3 }, 5*time.Second, 10*time.Millisecond)

	mock.mu.Lock()
	reread := 0
	for _, n := range mock.served {
		if n > 1 {
			reread++
		}
	}
	mock.mu.Unlock()
	require.Positive(t, reread, "test must make the adapter re-read at least one event")

	ids := shippedIDs(sink)
	assert.Len(t, ids, total)
	for id, n := range ids {
		require.Equal(t, 1, n, "event %s shipped more than once", id)
	}
	// What shipped is the first version served.
	for _, m := range sink.snapshot() {
		got := utils.Dict(m.JsonPayload)
		actor := got["actors"].([]interface{})[0].(map[string]interface{})
		require.Equal(t, "salesforce.User", actor["entitySubType"], "event %s", got.FindOneString("id"))
	}
}

func TestEventArrivingMidRunShipsOnce(t *testing.T) {
	now := time.Now()
	mock := newMockObsidian(testToken)
	mock.add(realisticEvent("early", now.Add(-10*time.Minute), now.Add(-5*time.Minute)))

	_, sink, _ := startAdapter(t, mock, nil)
	waitForCount(t, sink, 1)

	// An event Obsidian processes after the adapter's first poll.
	mock.add(realisticEvent("late", time.Now(), time.Now()))
	waitForCount(t, sink, 2)

	nRequests := len(mock.requestLog())
	require.Eventually(t, func() bool { return len(mock.requestLog()) >= nRequests+4 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, map[string]int{"early": 1, "late": 1}, shippedIDs(sink))
}

func TestLateArrivingEventIsCollectedByProcessedTime(t *testing.T) {
	// The event happened two days ago (outside the initial lookback) but
	// Obsidian only just processed it: polling on processedTime catches it.
	now := time.Now()
	mock := newMockObsidian(testToken)
	mock.add(realisticEvent("old-but-new", now.Add(-48*time.Hour), now.Add(-time.Minute)))
	// Processed before the initial lookback: not collected.
	mock.add(realisticEvent("too-old", now.Add(-49*time.Hour), now.Add(-2*time.Hour)))

	_, sink, _ := startAdapter(t, mock, nil)
	waitForCount(t, sink, 1)
	require.Eventually(t, func() bool { return len(mock.requestLog()) >= 3 }, 5*time.Second, 10*time.Millisecond)

	assert.Equal(t, map[string]int{"old-but-new": 1}, shippedIDs(sink))
	m := sink.snapshot()[0]
	assert.Equal(t, uint64(now.Add(-48*time.Hour).Truncate(time.Millisecond).UnixMilli()), m.TimestampMs,
		"event time is the original datetime, not the processing time")
}

func TestMultiPageWalk(t *testing.T) {
	now := time.Now()
	mock := newMockObsidian(testToken)
	for i := 0; i < 7; i++ {
		mock.add(realisticEvent(fmt.Sprintf("evt-%d", i), now.Add(-time.Hour), now.Add(-time.Duration(30-i)*time.Minute)))
	}

	_, sink, _ := startAdapter(t, mock, func(c *ObsidianConfig) { c.PageSize = 2 })
	waitForCount(t, sink, 7)

	reqs := mock.requestLog()
	require.GreaterOrEqual(t, len(reqs), 4)
	// The first poll walks the cursor: offsets 0, 2, 4, 6 with limit 2.
	for i, wantOffset := range []int{0, 2, 4, 6} {
		assert.Equal(t, 2, reqs[i].Limit)
		assert.Equal(t, wantOffset, reqs[i].Offset)
		assert.Equal(t, reqs[0].Since, reqs[i].Since, "pages of one walk share the window")
	}

	// Shipped in processedTime order, each exactly once.
	for i, m := range sink.snapshot() {
		assert.Equal(t, fmt.Sprintf("evt-%d", i), utils.Dict(m.JsonPayload).FindOneString("id"))
	}
}

func TestBacklogBeyondExportCeilingIsDrained(t *testing.T) {
	// 2500 events is more than one non-bulk export can return. The mock
	// rejects any page past result 1000, so this only passes if the adapter
	// restarts its window instead of paging deeper.
	const total = 2500
	now := time.Now()
	base := now.Add(-50 * time.Minute)
	mock := newMockObsidian(testToken)
	for i := 0; i < total; i++ {
		mock.add(realisticEvent(fmt.Sprintf("evt-%04d", i), base, base.Add(time.Duration(i)*time.Second)))
	}

	var warnings atomic.Int32
	_, sink, _ := startAdapter(t, mock, func(c *ObsidianConfig) {
		c.PageSize = 250
		c.ClientOptions.OnWarning = func(msg string) { warnings.Add(1); t.Logf("WRN: %s", msg) }
	})
	waitForCount(t, sink, total)

	ids := shippedIDs(sink)
	assert.Len(t, ids, total)
	for id, n := range ids {
		require.Equal(t, 1, n, "event %s shipped more than once", id)
	}
	for _, r := range mock.requestLog() {
		assert.LessOrEqual(t, r.Offset+r.Limit, exportCeiling)
	}
	assert.Zero(t, warnings.Load(), "draining a backlog should not produce warnings")
}

func TestDSLQueryIsPassedThrough(t *testing.T) {
	now := time.Now()
	mock := newMockObsidian(testToken)
	mock.add(withService(realisticEvent("sf", now.Add(-time.Hour), now.Add(-10*time.Minute)), "Salesforce"))
	mock.add(withService(realisticEvent("gh", now.Add(-time.Hour), now.Add(-9*time.Minute)), "GitHub"))

	_, sink, _ := startAdapter(t, mock, func(c *ObsidianConfig) { c.Query = `service.name: "GitHub"` })
	waitForCount(t, sink, 1)
	require.Eventually(t, func() bool { return len(mock.requestLog()) >= 3 }, 5*time.Second, 10*time.Millisecond)

	assert.Equal(t, map[string]int{"gh": 1}, shippedIDs(sink))
	assert.Equal(t, `service.name: "GitHub"`, mock.requestLog()[0].Query)
}

func TestBadTokenWarnsAndShipsNothing(t *testing.T) {
	for _, mode := range []string{"http", "graphql"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now()
			mock := newMockObsidian("the-real-token")
			mock.authMode = mode
			mock.add(realisticEvent("evt", now.Add(-time.Hour), now.Add(-10*time.Minute)))

			var authWarnings atomic.Int32
			_, sink, chStopped := startAdapter(t, mock, func(c *ObsidianConfig) {
				c.ClientOptions.OnWarning = func(msg string) {
					if strings.Contains(msg, "token rejected") {
						authWarnings.Add(1)
					}
					t.Logf("WRN: %s", msg)
				}
			})

			// It keeps trying every poll (one request each: auth errors are
			// not retried) and never ships or calls the fatal OnError.
			require.Eventually(t, func() bool { return authWarnings.Load() >= 3 }, 5*time.Second, 10*time.Millisecond)
			assert.Zero(t, sink.count())
			select {
			case <-chStopped:
				t.Fatal("adapter stopped on an auth failure; it should keep polling")
			default:
			}
		})
	}
}

func TestTransientErrorIsRetried(t *testing.T) {
	now := time.Now()
	mock := newMockObsidian(testToken)
	mock.failNext, mock.failStatus = 2, http.StatusServiceUnavailable
	mock.add(realisticEvent("evt", now.Add(-time.Hour), now.Add(-10*time.Minute)))

	_, sink, _ := startAdapter(t, mock, nil)
	waitForCount(t, sink, 1)
	assert.Equal(t, map[string]int{"evt": 1}, shippedIDs(sink))
}

func TestFailedPollResumesWithoutGapOrDuplicate(t *testing.T) {
	// The first page of the walk succeeds, then the source fails for longer
	// than the retry budget. The next poll must resume from the newest event
	// already shipped -- not skip ahead, and not re-ship.
	now := time.Now()
	mock := newMockObsidian(testToken)
	for i := 0; i < 4; i++ {
		mock.add(realisticEvent(fmt.Sprintf("evt-%d", i), now.Add(-time.Hour), now.Add(-time.Duration(30-i)*time.Minute)))
	}

	var injected atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mock.mu.Lock()
		n := len(mock.requests)
		mock.mu.Unlock()
		if n == 1 && !injected.Load() {
			// After the first page: fail the retry budget (3 attempts).
			mock.mu.Lock()
			mock.failNext, mock.failStatus = 3, http.StatusBadGateway
			mock.mu.Unlock()
			injected.Store(true)
		}
		mock.handler(t)(w, r)
	}))
	defer server.Close()

	conf := ObsidianConfig{
		ClientOptions:   testClientOptions(t),
		Token:           testToken,
		URL:             server.URL,
		PageSize:        2,
		PollInterval:    50 * time.Millisecond,
		InitialLookback: time.Hour,
		SettleDelay:     time.Millisecond,
		RetryBaseDelay:  time.Millisecond,
		MaxRetryDelay:   time.Millisecond,
	}
	sink := &captureSink{}
	a, _, err := newObsidianAdapter(context.Background(), conf, sink)
	require.NoError(t, err)
	defer a.Close()

	waitForCount(t, sink, 4)
	assert.Equal(t, map[string]int{"evt-0": 1, "evt-1": 1, "evt-2": 1, "evt-3": 1}, shippedIDs(sink))
}

func TestSettleDelayHoldsBackFreshEvents(t *testing.T) {
	now := time.Now()
	mock := newMockObsidian(testToken)
	mock.add(realisticEvent("settled", now.Add(-time.Hour), now.Add(-10*time.Minute)))
	mock.add(realisticEvent("fresh", now, now.Add(-10*time.Second)))

	_, sink, _ := startAdapter(t, mock, func(c *ObsidianConfig) { c.SettleDelay = time.Minute })
	waitForCount(t, sink, 1)
	require.Eventually(t, func() bool { return len(mock.requestLog()) >= 3 }, 5*time.Second, 10*time.Millisecond)

	assert.Equal(t, map[string]int{"settled": 1}, shippedIDs(sink))
	for _, r := range mock.requestLog() {
		assert.True(t, time.Since(r.Until) >= time.Minute-time.Second, "window upper bound trails now by settle_delay")
	}
}

func TestCloseIsIdempotentAndStops(t *testing.T) {
	mock := newMockObsidian(testToken)
	a, _, chStopped := startAdapter(t, mock, nil)
	require.NoError(t, a.Close())
	require.NoError(t, a.Close())
	select {
	case <-chStopped:
	case <-time.After(5 * time.Second):
		t.Fatal("adapter did not stop")
	}
}

func TestValidateDefaults(t *testing.T) {
	c := ObsidianConfig{ClientOptions: testClientOptions(t), Token: " tok "}
	require.NoError(t, c.Validate())
	assert.Equal(t, "tok", c.Token)
	assert.Equal(t, DefaultURL, c.URL)
	assert.Equal(t, defaultPageSize, c.PageSize)
	assert.Equal(t, defaultPollInterval, c.PollInterval)
	assert.Equal(t, defaultInitialLookback, c.InitialLookback)
	assert.Equal(t, defaultSettleDelay, c.SettleDelay)
	assert.Equal(t, defaultDedupeTTL, c.DedupeTTL)

	c = ObsidianConfig{ClientOptions: testClientOptions(t), Token: "tok", PageSize: 5000}
	require.NoError(t, c.Validate())
	assert.Equal(t, maxPageSize, c.PageSize)

	c = ObsidianConfig{ClientOptions: testClientOptions(t)}
	assert.EqualError(t, c.Validate(), "missing token")

	c = ObsidianConfig{ClientOptions: testClientOptions(t), Token: "tok", SettleDelay: -time.Second}
	assert.Error(t, c.Validate())
}

func TestParseEventsResponse(t *testing.T) {
	t.Run("partial errors keep data", func(t *testing.T) {
		page, err := parseEventsResponse([]byte(`{
			"data": {"getEvents": {"cursor": null, "hasMoreResults": false, "results": [{"id": "a"}]}},
			"errors": [{"message": "could not resolve location", "path": ["getEvents", "results", 0, "location"]}]
		}`))
		require.NoError(t, err)
		require.Len(t, page.Events, 1)
		assert.Equal(t, []string{"could not resolve location"}, page.PartialErrors)
	})
	t.Run("errors without data fail", func(t *testing.T) {
		_, err := parseEventsResponse([]byte(`{"data": null, "errors": [{"message": "boom", "extensions": {"code": "RATE_LIMITED"}}]}`))
		require.Error(t, err)
		assert.True(t, isTransientError(err), "a rate-limit code is retried")
	})
	t.Run("missing hasMoreResults fails", func(t *testing.T) {
		_, err := parseEventsResponse([]byte(`{"data": {"getEvents": {"results": []}}}`))
		assert.Error(t, err)
	})
	t.Run("not json", func(t *testing.T) {
		_, err := parseEventsResponse([]byte(`<html>`))
		assert.Error(t, err)
	})
}

func TestErrorClassification(t *testing.T) {
	assert.True(t, isTransientError(&HTTPError{StatusCode: 500}))
	assert.True(t, isTransientError(&HTTPError{StatusCode: 429}))
	assert.False(t, isTransientError(&HTTPError{StatusCode: 400}))
	assert.False(t, isTransientError(&HTTPError{StatusCode: 401}))
	assert.True(t, isTransientError(fmt.Errorf("%w: dial tcp", errRequest)))
	assert.False(t, isTransientError(context.Canceled))
	assert.True(t, isAuthError(&HTTPError{StatusCode: 403}))
	assert.True(t, isAuthError(&GraphQLError{Codes: []string{"UNAUTHENTICATED"}}))
	assert.False(t, isAuthError(&GraphQLError{Codes: []string{"BAD_USER_INPUT"}}))
}
