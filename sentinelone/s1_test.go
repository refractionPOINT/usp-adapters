package usp_sentinelone

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAdapterRetriesOnTransientErrors verifies that the adapter retries
// when it encounters transient API errors (500, 502, 503, etc.) instead of
// terminating permanently.
// This test verifies the fix for GitHub issue #3990.
func TestAdapterRetriesOnTransientErrors(t *testing.T) {
	var requestCount atomic.Int32

	// Mock server that fails twice with 500, then succeeds
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := requestCount.Add(1)
		if count <= 2 {
			// First two requests: transient errors
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"errors":[{"code":5000010,"message":"Server could not process the request"}]}`))
			return
		}
		// Third request: success with empty data
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"data":       []map[string]interface{}{},
			"nextCursor": nil,
		})
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conf := SentinelOneConfig{
		Domain:              server.URL,
		APIKey:              "test-api-key",
		URLs:                "/web/api/v2.1/activities",
		TimeBetweenRequests: 100 * time.Millisecond,
		RetryBaseDelay:      50 * time.Millisecond, // Short delay for testing
		MaxRetryAttempts:    3,
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError: func(err error) {
				t.Logf("ERROR: %v", err)
			},
			OnWarning: func(msg string) {
				t.Logf("WARNING: %s", msg)
			},
			DebugLog: func(msg string) {
				t.Logf("DEBUG: %s", msg)
			},
		},
	}

	adapter, chStopped, err := NewSentinelOneAdapter(ctx, conf)
	require.NoError(t, err, "Failed to create adapter")

	// Give the adapter time to make requests and retry
	time.Sleep(500 * time.Millisecond)

	// Check if adapter is still running (expected after fix)
	select {
	case <-chStopped:
		t.Fatal("Adapter stopped unexpectedly - it should retry on transient errors")
	default:
		// Adapter is still running - correct behavior
	}

	finalRequestCount := requestCount.Load()

	// After the fix, we expect at least 3 requests (2 failures + 1 success)
	assert.GreaterOrEqual(t, finalRequestCount, int32(3),
		"Expected at least 3 requests (2 retries + 1 success), got %d", finalRequestCount)

	// Verify adapter is still running (doStop should NOT be set)
	assert.False(t, adapter.doStop.IsSet(),
		"doStop should NOT be set - adapter should continue running after transient errors")

	adapter.Close()
}

// TestAdapterStopsOnPermanentErrors verifies that the adapter stops
// when it encounters permanent errors (401, 403, 404).
func TestAdapterStopsOnPermanentErrors(t *testing.T) {
	testCases := []struct {
		name       string
		statusCode int
	}{
		{"401_Unauthorized", 401},
		{"403_Forbidden", 403},
		{"404_NotFound", 404},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var requestCount atomic.Int32

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requestCount.Add(1)
				w.WriteHeader(tc.statusCode)
				w.Write([]byte(`{"error": "permanent error"}`))
			}))
			defer server.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			conf := SentinelOneConfig{
				Domain:              server.URL,
				APIKey:              "test-api-key",
				URLs:                "/web/api/v2.1/activities",
				TimeBetweenRequests: 100 * time.Millisecond,
				RetryBaseDelay:      50 * time.Millisecond,
				MaxRetryAttempts:    3,
				ClientOptions: uspclient.ClientOptions{
					TestSinkMode: true,
					OnError:      func(err error) {},
					DebugLog:     func(msg string) {},
				},
			}

			adapter, chStopped, err := NewSentinelOneAdapter(ctx, conf)
			require.NoError(t, err)

			// Wait for adapter to stop
			select {
			case <-chStopped:
				// Adapter stopped - correct behavior for permanent errors
			case <-time.After(2 * time.Second):
				t.Fatalf("Adapter should have stopped on permanent error %d", tc.statusCode)
			}

			// Should have made exactly 1 request (no retries for permanent errors)
			assert.Equal(t, int32(1), requestCount.Load(),
				"Should make exactly 1 request for permanent error %d (no retries)", tc.statusCode)

			// doStop should be set
			assert.True(t, adapter.doStop.IsSet(),
				"doStop should be set for permanent error %d", tc.statusCode)

			adapter.Close()
		})
	}
}

// TestTransientErrorsAreRetried verifies that all transient HTTP status codes
// trigger retry behavior with proper delays.
func TestTransientErrorsAreRetried(t *testing.T) {
	testCases := []struct {
		name       string
		statusCode int
	}{
		{"500_InternalServerError", 500},
		{"502_BadGateway", 502},
		{"503_ServiceUnavailable", 503},
		{"504_GatewayTimeout", 504},
		{"429_TooManyRequests", 429},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Use two endpoints: one that fails with transient error, one that always succeeds
			// Compare their request counts to verify retry delays are being applied
			var failingEndpointRequests atomic.Int32
			var successEndpointRequests atomic.Int32

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/web/api/v2.1/activities":
					// This endpoint fails once with transient error, then succeeds
					count := failingEndpointRequests.Add(1)
					if count == 1 {
						w.WriteHeader(tc.statusCode)
						w.Write([]byte(`{"error": "transient error"}`))
						return
					}
					w.WriteHeader(http.StatusOK)
					json.NewEncoder(w).Encode(map[string]interface{}{
						"data":       []map[string]interface{}{},
						"nextCursor": nil,
					})
				case "/web/api/v2.1/threats":
					// Reference endpoint - always succeeds immediately
					successEndpointRequests.Add(1)
					w.WriteHeader(http.StatusOK)
					json.NewEncoder(w).Encode(map[string]interface{}{
						"data":       []map[string]interface{}{},
						"nextCursor": nil,
					})
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			conf := SentinelOneConfig{
				Domain:              server.URL,
				APIKey:              "test-api-key",
				URLs:                "/web/api/v2.1/activities,/web/api/v2.1/threats",
				TimeBetweenRequests: 50 * time.Millisecond,
				RetryBaseDelay:      100 * time.Millisecond, // Significant delay to show difference
				MaxRetryAttempts:    3,
				ClientOptions: uspclient.ClientOptions{
					TestSinkMode: true,
					OnError:      func(err error) {},
					OnWarning:    func(msg string) {},
					DebugLog:     func(msg string) {},
				},
			}

			adapter, chStopped, err := NewSentinelOneAdapter(ctx, conf)
			require.NoError(t, err)

			// Let adapter run - enough time for retry + several successful cycles
			time.Sleep(500 * time.Millisecond)

			// Adapter should still be running
			select {
			case <-chStopped:
				t.Fatalf("Adapter stopped on transient error %d - should have retried", tc.statusCode)
			default:
				// Still running - correct
			}

			failing := failingEndpointRequests.Load()
			success := successEndpointRequests.Load()

			t.Logf("Status %d: failing endpoint=%d, success endpoint=%d requests", tc.statusCode, failing, success)

			// The failing endpoint should have made at least 2 requests (1 fail + 1 success after retry)
			assert.GreaterOrEqual(t, failing, int32(2),
				"Failing endpoint should have retried on %d error", tc.statusCode)

			// Key ratio assertion: success endpoint should have more requests than failing endpoint
			// because the failing endpoint spent time in exponential backoff (100ms*2^0=100ms on first retry)
			// In 500ms with 50ms between requests:
			// - Success: ~10 requests (500ms / 50ms)
			// - Failing: fewer because first cycle had 100ms retry delay
			assert.Greater(t, success, failing,
				"Success endpoint should have more requests than failing endpoint (retry delay effect)")

			// doStop should NOT be set
			assert.False(t, adapter.doStop.IsSet(),
				"doStop should NOT be set after transient error %d", tc.statusCode)

			adapter.Close()
		})
	}
}

// TestEndpointsContinueIndependently verifies that one endpoint's transient
// error doesn't stop other endpoints (fix for shared doStop issue).
func TestEndpointsContinueIndependently(t *testing.T) {
	var activitiesRequests atomic.Int32
	var alertsRequests atomic.Int32
	var threatsRequests atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		switch path {
		case "/web/api/v2.1/activities":
			activitiesRequests.Add(1)
			// This endpoint always returns 500
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error": "transient error"}`))
		case "/web/api/v2.1/cloud-detection/alerts":
			alertsRequests.Add(1)
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data":       []map[string]interface{}{},
				"nextCursor": nil,
			})
		case "/web/api/v2.1/threats":
			threatsRequests.Add(1)
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data":       []map[string]interface{}{},
				"nextCursor": nil,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conf := SentinelOneConfig{
		Domain:              server.URL,
		APIKey:              "test-api-key",
		URLs:                "", // Empty means default: activities, alerts, threats
		TimeBetweenRequests: 50 * time.Millisecond,
		RetryBaseDelay:      50 * time.Millisecond,
		MaxRetryAttempts:    3,
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError:      func(err error) { t.Logf("ERROR: %v", err) },
			OnWarning:    func(msg string) { t.Logf("WARNING: %s", msg) },
			DebugLog:     func(msg string) {},
		},
	}

	adapter, chStopped, err := NewSentinelOneAdapter(ctx, conf)
	require.NoError(t, err)

	// Let the adapter run for a bit
	time.Sleep(1 * time.Second)

	// Adapter should still be running
	select {
	case <-chStopped:
		t.Fatal("Adapter stopped - other endpoints should continue despite activities endpoint failures")
	default:
		// Still running - correct
	}

	activities := activitiesRequests.Load()
	alerts := alertsRequests.Load()
	threats := threatsRequests.Load()

	t.Logf("Request counts - activities: %d, alerts: %d, threats: %d", activities, alerts, threats)

	// Key insight: alerts/threats should make MORE requests than activities because:
	// - Activities spends time in exponential backoff delays (50ms*2^0=50ms, 50ms*2^1=100ms)
	// - Total retry delay per cycle: 150ms (no delay after final attempt)
	// - Alerts/threats complete immediately and only wait TimeBetweenRequests (50ms)
	//
	// Expected in 1 second:
	// - Activities: ~9 requests (3 attempts × ~3 cycles, with ~200ms per cycle including delays)
	// - Alerts/Threats: ~20 requests (1000ms / 50ms between requests)
	//
	// If retry delays weren't working, activities would make as many requests as alerts.

	// Activities should have made at least 3 requests (one full retry cycle)
	assert.GreaterOrEqual(t, activities, int32(3),
		"Activities endpoint should have made at least one full retry cycle (3 attempts)")

	// Critical assertion: alerts/threats must make MORE requests than activities
	// This proves that activities is spending time in retry delays
	assert.Greater(t, alerts, activities,
		"Alerts should make more requests than activities (activities is delayed by retries)")
	assert.Greater(t, threats, activities,
		"Threats should make more requests than activities (activities is delayed by retries)")

	// doStop should NOT be set (transient errors don't stop the adapter)
	assert.False(t, adapter.doStop.IsSet(),
		"doStop should NOT be set - transient errors should not stop the adapter")

	adapter.Close()
}

// TestIsTransientError verifies the error classification logic.
func TestIsTransientError(t *testing.T) {
	testCases := []struct {
		name        string
		err         error
		isTransient bool
	}{
		// Transient HTTP errors (using HTTPError type)
		{"500 error", &HTTPError{StatusCode: 500, URL: "http://test", Body: "error"}, true},
		{"502 error", &HTTPError{StatusCode: 502, URL: "http://test", Body: "error"}, true},
		{"503 error", &HTTPError{StatusCode: 503, URL: "http://test", Body: "error"}, true},
		{"504 error", &HTTPError{StatusCode: 504, URL: "http://test", Body: "error"}, true},
		{"429 error", &HTTPError{StatusCode: 429, URL: "http://test", Body: "error"}, true},

		// Network error (string-based)
		{"network error", errors.New(`failed to execute request "http://test": connection refused`), true},

		// A malformed/empty base URL surfaces as an "unsupported protocol
		// scheme" (or "missing protocol scheme") wrapped in the SDK's "failed
		// to execute request" text. This is a permanent misconfiguration, not a
		// transient network blip, so it must not be retried forever.
		{"unsupported protocol scheme", fmt.Errorf("failed to execute request %q: %v", "/web/api/v2.1/threats",
			errors.New(`Get "/web/api/v2.1/threats": unsupported protocol scheme ""`)), false},
		{"missing protocol scheme", fmt.Errorf("failed to execute request %q: %v", "//example.net/web",
			errors.New(`parse "//example.net/web": missing protocol scheme`)), false},

		// Permanent HTTP errors (using HTTPError type)
		{"401 error", &HTTPError{StatusCode: 401, URL: "http://test", Body: "unauthorized"}, false},
		{"403 error", &HTTPError{StatusCode: 403, URL: "http://test", Body: "forbidden"}, false},
		{"404 error", &HTTPError{StatusCode: 404, URL: "http://test", Body: "not found"}, false},
		{"400 error", &HTTPError{StatusCode: 400, URL: "http://test", Body: "bad request"}, false},

		// Edge cases
		// A rejected GraphQL query stays permanent even when the server's
		// message happens to read like a network failure.
		{"graphql error", &GraphQLError{URL: "http://test", Messages: []string{"failed to execute request upstream"}}, false},
		{"nil error", nil, false},
		{"unknown error", errors.New("some random error"), false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := isTransientError(tc.err)
			assert.Equal(t, tc.isTransient, result,
				"isTransientError(%v) = %v, want %v", tc.err, result, tc.isTransient)
		})
	}
}

// TestHTTPError verifies the HTTPError type behavior.
func TestHTTPError(t *testing.T) {
	t.Run("Error method format", func(t *testing.T) {
		err := &HTTPError{
			StatusCode: 500,
			URL:        "http://example.com/api",
			Body:       "internal server error",
		}
		expected := `unexpected status code 500 for "http://example.com/api": internal server error`
		assert.Equal(t, expected, err.Error())
	})

	t.Run("errors.As extraction", func(t *testing.T) {
		originalErr := &HTTPError{StatusCode: 503, URL: "http://test", Body: "unavailable"}
		wrappedErr := fmt.Errorf("GetFromAPI(): %w", originalErr)

		var httpErr *HTTPError
		assert.True(t, errors.As(wrappedErr, &httpErr), "should extract HTTPError from wrapped error")
		assert.Equal(t, 503, httpErr.StatusCode)
	})

	t.Run("implements error interface", func(t *testing.T) {
		var err error = &HTTPError{StatusCode: 404, URL: "http://test", Body: "not found"}
		assert.Contains(t, err.Error(), "404")
	})
}

// TestExponentialBackoffWithCap verifies exponential backoff with max delay cap.
func TestExponentialBackoffWithCap(t *testing.T) {
	var capturedDelays []time.Duration
	var mu sync.Mutex

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Always return 500 to trigger retries
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"error": "server error"}`))
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conf := SentinelOneConfig{
		Domain:              server.URL,
		APIKey:              "test-api-key",
		URLs:                "/web/api/v2.1/activities",
		TimeBetweenRequests: 2 * time.Second, // Long enough to not interfere
		RetryBaseDelay:      50 * time.Millisecond,
		MaxRetryDelay:       150 * time.Millisecond, // Cap at 150ms
		MaxRetryAttempts:    5,                      // More attempts to test cap
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError:      func(err error) {},
			OnWarning: func(msg string) {
				// Parse delay from warning message
				// Message format: "transient error (attempt X/Y), waiting Zms before retry: ..."
				mu.Lock()
				defer mu.Unlock()
				var attempt, maxAttempts int
				var delayStr string
				if _, err := fmt.Sscanf(msg, "transient error (attempt %d/%d), waiting %s before retry:", &attempt, &maxAttempts, &delayStr); err == nil {
					if delay, err := time.ParseDuration(delayStr); err == nil {
						capturedDelays = append(capturedDelays, delay)
					}
				}
			},
			DebugLog: func(msg string) {},
		},
	}

	adapter, _, err := NewSentinelOneAdapter(ctx, conf)
	require.NoError(t, err)

	// Wait for one full retry cycle (4 retries with delays)
	time.Sleep(800 * time.Millisecond)

	mu.Lock()
	delays := make([]time.Duration, len(capturedDelays))
	copy(delays, capturedDelays)
	mu.Unlock()

	// Should have at least 4 delay entries from one retry cycle
	require.GreaterOrEqual(t, len(delays), 4, "Expected at least 4 retry delays, got %d", len(delays))

	// Verify exponential backoff with cap:
	// attempt 0: 50ms * 2^0 = 50ms
	// attempt 1: 50ms * 2^1 = 100ms
	// attempt 2: 50ms * 2^2 = 200ms -> capped to 150ms
	// attempt 3: 50ms * 2^3 = 400ms -> capped to 150ms
	assert.Equal(t, 50*time.Millisecond, delays[0], "First delay should be 50ms")
	assert.Equal(t, 100*time.Millisecond, delays[1], "Second delay should be 100ms")
	assert.Equal(t, 150*time.Millisecond, delays[2], "Third delay should be capped at 150ms")
	assert.Equal(t, 150*time.Millisecond, delays[3], "Fourth delay should be capped at 150ms")

	adapter.Close()
}

// TestRetryExhaustion verifies that after exhausting all retries, the adapter
// continues (doesn't stop) but reports the error, with proper retry delays.
func TestRetryExhaustion(t *testing.T) {
	// Use two endpoints: one that always fails (exhausts retries), one that always succeeds
	// Compare request counts to verify retry delays are being applied
	var failingEndpointRequests atomic.Int32
	var successEndpointRequests atomic.Int32
	var mu sync.Mutex
	var capturedErrors []error

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/web/api/v2.1/activities":
			// Always fails - will exhaust retries
			failingEndpointRequests.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error": "always failing"}`))
		case "/web/api/v2.1/threats":
			// Reference endpoint - always succeeds
			successEndpointRequests.Add(1)
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data":       []map[string]interface{}{},
				"nextCursor": nil,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conf := SentinelOneConfig{
		Domain:              server.URL,
		APIKey:              "test-api-key",
		URLs:                "/web/api/v2.1/activities,/web/api/v2.1/threats",
		TimeBetweenRequests: 50 * time.Millisecond,
		RetryBaseDelay:      50 * time.Millisecond,
		MaxRetryAttempts:    3,
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError: func(err error) {
				mu.Lock()
				capturedErrors = append(capturedErrors, err)
				mu.Unlock()
			},
			OnWarning: func(msg string) {},
			DebugLog:  func(msg string) {},
		},
	}

	adapter, chStopped, err := NewSentinelOneAdapter(ctx, conf)
	require.NoError(t, err)

	// Let adapter run for enough time to exhaust retries multiple times
	time.Sleep(1 * time.Second)

	// Adapter should still be running (not stopped by exhausted retries)
	select {
	case <-chStopped:
		t.Fatal("Adapter stopped after exhausting retries - should continue and try again later")
	default:
		// Still running - correct
	}

	failing := failingEndpointRequests.Load()
	success := successEndpointRequests.Load()

	t.Logf("Request counts - failing: %d, success: %d", failing, success)

	// Failing endpoint should have made multiple retry attempts
	// Each cycle: 3 attempts + exponential backoff delays (50ms*2^0 + 50ms*2^1 = 150ms) + TimeBetweenRequests (50ms) ≈ 200ms
	// In 1 second: ~5 cycles × 3 attempts = ~15 requests
	assert.GreaterOrEqual(t, failing, int32(3),
		"Should have made at least one full retry cycle (3 attempts)")

	// Key ratio assertion: success endpoint should make MORE requests than failing endpoint
	// Success: ~20 requests (1000ms / 50ms between requests)
	// Failing: ~9 requests (delayed by retries)
	assert.Greater(t, success, failing,
		"Success endpoint should have more requests than failing endpoint (retry delays slow down failing endpoint)")

	// Should have received error callbacks about exhausted retries
	mu.Lock()
	hasExhaustionError := false
	for _, e := range capturedErrors {
		if e != nil && len(e.Error()) > 0 {
			hasExhaustionError = true
			break
		}
	}
	mu.Unlock()
	assert.True(t, hasExhaustionError, "Should have received error callback after exhausting retries")

	// doStop should NOT be set - adapter continues after exhausting retries
	assert.False(t, adapter.doStop.IsSet(),
		"doStop should NOT be set after exhausting retries - adapter should continue")

	adapter.Close()
}

// memorySink is an in-memory uspSink that captures shipped messages so tests
// can assert on what the adapter would have sent to LimaCharlie.
type memorySink struct {
	mu       sync.Mutex
	messages []*protocol.DataMessage
}

func (s *memorySink) Ship(message *protocol.DataMessage, timeout time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = append(s.messages, message)
	return nil
}

func (s *memorySink) Drain(timeout time.Duration) error { return nil }

func (s *memorySink) Close() ([]*protocol.DataMessage, error) { return nil, nil }

func (s *memorySink) byEventType(eventType string) []*protocol.DataMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []*protocol.DataMessage{}
	for _, m := range s.messages {
		if m.EventType == eventType {
			out = append(out, m)
		}
	}
	return out
}

// TestSiteAndAccountScopingAppliedToRequests verifies that configured
// site_ids/account_ids are sent as the standard siteIds/accountIds query
// filters on every polled endpoint, with whitespace in the CSV normalized.
func TestSiteAndAccountScopingAppliedToRequests(t *testing.T) {
	var sawActivities, sawAgents atomic.Bool
	var activitiesQuery, agentsQuery atomic.Value

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/web/api/v2.1/activities":
			sawActivities.Store(true)
			activitiesQuery.Store(r.URL.Query())
		case "/web/api/v2.1/agents":
			sawAgents.Store(true)
			agentsQuery.Store(r.URL.Query())
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"data":       []map[string]interface{}{},
			"nextCursor": nil,
		})
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conf := SentinelOneConfig{
		Domain:              server.URL,
		APIKey:              "test-api-key",
		URLs:                "/web/api/v2.1/activities",
		SiteIDs:             " 1000000000000000201 , 1000000000000000202 ",
		AccountIDs:          "1000000000000000301",
		CollectAgents:       true,
		AgentsPollInterval:  50 * time.Millisecond,
		TimeBetweenRequests: 50 * time.Millisecond,
		RetryBaseDelay:      50 * time.Millisecond,
		MaxRetryAttempts:    3,
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError:      func(err error) { t.Logf("ERROR: %v", err) },
			OnWarning:    func(msg string) { t.Logf("WARNING: %s", msg) },
			DebugLog:     func(msg string) {},
		},
	}

	adapter, _, err := NewSentinelOneAdapter(ctx, conf)
	require.NoError(t, err)
	defer adapter.Close()

	require.Eventually(t, func() bool { return sawActivities.Load() && sawAgents.Load() },
		5*time.Second, 10*time.Millisecond, "both endpoints should have been polled")

	for name, q := range map[string]url.Values{
		"activities": activitiesQuery.Load().(url.Values),
		"agents":     agentsQuery.Load().(url.Values),
	} {
		assert.Equal(t, "1000000000000000201,1000000000000000202", q.Get("siteIds"),
			"%s should be scoped to the configured sites", name)
		assert.Equal(t, "1000000000000000301", q.Get("accountIds"),
			"%s should be scoped to the configured accounts", name)
	}

	agentsQ := agentsQuery.Load().(url.Values)
	assert.Equal(t, "false", agentsQ.Get("isDecommissioned"),
		"agent inventory should exclude decommissioned agents")
	assert.Equal(t, agentsPageLimit, agentsQ.Get("limit"))
}

// TestAgentsInventoryShipsOncePerUpdate verifies the agents inventory feed:
// the first poll walks all pages and ships every agent, later polls only ship
// agents whose updatedAt changed.
func TestAgentsInventoryShipsOncePerUpdate(t *testing.T) {
	agentA := map[string]interface{}{
		"id":           "1000000000000000001",
		"uuid":         "aaaaaaaa-1111-2222-3333-444444444444",
		"computerName": "HOST-A",
		"updatedAt":    "2026-07-07T10:00:00.000000Z",
	}
	agentB := map[string]interface{}{
		"id":           "1000000000000000002",
		"uuid":         "bbbbbbbb-1111-2222-3333-444444444444",
		"computerName": "HOST-B",
		"updatedAt":    "2026-07-07T10:00:00.000000Z",
	}

	var agentsPolls atomic.Int32
	var updateB atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/web/api/v2.1/activities":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data":       []map[string]interface{}{},
				"nextCursor": nil,
			})
		case "/web/api/v2.1/agents":
			// Two pages: agent A with a cursor, then agent B. The cursor is
			// nested under "pagination" exactly as the live API returns it —
			// there is no top-level nextCursor.
			if r.URL.Query().Get("cursor") == "" {
				agentsPolls.Add(1)
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(map[string]interface{}{
					"data": []map[string]interface{}{agentA},
					"pagination": map[string]interface{}{
						"totalItems": 2,
						"nextCursor": "next-page",
					},
				})
				return
			}
			b := agentB
			if updateB.Load() {
				b = map[string]interface{}{}
				for k, v := range agentB {
					b[k] = v
				}
				b["updatedAt"] = "2026-07-07T11:00:00.000000Z"
			}
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data": []map[string]interface{}{b},
				"pagination": map[string]interface{}{
					"totalItems": 2,
					"nextCursor": nil,
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sink := &memorySink{}
	conf := SentinelOneConfig{
		Domain:              server.URL,
		APIKey:              "test-api-key",
		URLs:                "/web/api/v2.1/activities",
		CollectAgents:       true,
		AgentsPollInterval:  50 * time.Millisecond,
		TimeBetweenRequests: 50 * time.Millisecond,
		RetryBaseDelay:      50 * time.Millisecond,
		MaxRetryAttempts:    3,
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError:      func(err error) { t.Logf("ERROR: %v", err) },
			OnWarning:    func(msg string) { t.Logf("WARNING: %s", msg) },
			DebugLog:     func(msg string) {},
		},
	}

	adapter, _, err := newSentinelOneAdapter(ctx, conf, sink)
	require.NoError(t, err)
	defer adapter.Close()

	// First poll: both agents (across two pages) ship exactly once.
	require.Eventually(t, func() bool { return len(sink.byEventType(agentsEventType)) >= 2 },
		5*time.Second, 10*time.Millisecond, "the initial inventory should ship every agent")

	// Let a few more polls run: nothing new ships while updatedAt is stable.
	require.Eventually(t, func() bool { return agentsPolls.Load() >= 3 },
		5*time.Second, 10*time.Millisecond)
	shipped := sink.byEventType(agentsEventType)
	require.Len(t, shipped, 2, "unchanged agents must not be re-shipped on later polls")
	hostnames := map[string]bool{}
	for _, m := range shipped {
		name, _ := m.JsonPayload["computerName"].(string)
		hostnames[name] = true
		assert.NotZero(t, m.TimestampMs)
	}
	assert.Equal(t, map[string]bool{"HOST-A": true, "HOST-B": true}, hostnames)

	// Bump agent B's updatedAt: exactly that one agent ships again.
	updateB.Store(true)
	require.Eventually(t, func() bool { return len(sink.byEventType(agentsEventType)) == 3 },
		5*time.Second, 10*time.Millisecond, "an updated agent should be re-shipped")
	last := sink.byEventType(agentsEventType)[2]
	name, _ := last.JsonPayload["computerName"].(string)
	assert.Equal(t, "HOST-B", name)
}

// TestAgentsInventoryShipsAgentWithoutUpdatedAt guards against the dedup
// zero-value collision: an agent whose updatedAt is missing must still ship on
// the first walk ("" must not read as already-shipped), and must not be
// re-shipped on later walks.
func TestAgentsInventoryShipsAgentWithoutUpdatedAt(t *testing.T) {
	var agentsPolls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/web/api/v2.1/activities":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(map[string]interface{}{"data": []map[string]interface{}{}})
		case "/web/api/v2.1/agents":
			agentsPolls.Add(1)
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data": []map[string]interface{}{{
					"id":           "1000000000000000003",
					"uuid":         "cccccccc-1111-2222-3333-444444444444",
					"computerName": "HOST-C",
					// no updatedAt
				}},
				"pagination": map[string]interface{}{"totalItems": 1, "nextCursor": nil},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sink := &memorySink{}
	conf := SentinelOneConfig{
		Domain:              server.URL,
		APIKey:              "test-api-key",
		URLs:                "/web/api/v2.1/activities",
		CollectAgents:       true,
		AgentsPollInterval:  50 * time.Millisecond,
		TimeBetweenRequests: 50 * time.Millisecond,
		RetryBaseDelay:      50 * time.Millisecond,
		MaxRetryAttempts:    3,
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError:      func(err error) { t.Logf("ERROR: %v", err) },
			OnWarning:    func(msg string) { t.Logf("WARNING: %s", msg) },
			DebugLog:     func(msg string) {},
		},
	}

	adapter, _, err := newSentinelOneAdapter(ctx, conf, sink)
	require.NoError(t, err)
	defer adapter.Close()

	// Ships once on the first walk...
	require.Eventually(t, func() bool { return len(sink.byEventType(agentsEventType)) == 1 },
		5*time.Second, 10*time.Millisecond, "an agent without updatedAt must still ship")

	// ...and is not re-shipped on later walks.
	require.Eventually(t, func() bool { return agentsPolls.Load() >= 3 },
		5*time.Second, 10*time.Millisecond)
	assert.Len(t, sink.byEventType(agentsEventType), 1,
		"an unchanged agent without updatedAt must not be re-shipped")
}

// TestConstructorFailsFastOnMissingDomain verifies the constructor rejects an
// empty domain up front, instead of building a malformed base URL that makes
// every request fail with a cryptic "unsupported protocol scheme" it then
// retries forever. This is the cloud-hosted launch path, which reaches the
// constructor without ever calling Validate().
func TestConstructorFailsFastOnMissingDomain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conf := SentinelOneConfig{
		Domain: "",
		APIKey: "test-api-key",
		URLs:   "/web/api/v2.1/activities",
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError:      func(err error) {},
			DebugLog:     func(msg string) {},
		},
	}

	adapter, chStopped, err := newSentinelOneAdapter(ctx, conf, &memorySink{})
	require.Error(t, err, "constructor should reject an empty domain")
	assert.EqualError(t, err, "missing domain")
	assert.Nil(t, adapter)
	assert.Nil(t, chStopped)
}

// TestConstructorNormalizesDomain verifies applyDefaults (run by the
// constructor) prefixes https:// on a bare domain and strips a trailing slash,
// so the SDK client is built with a well-formed base URL even when Validate()
// was never called.
func TestConstructorNormalizesDomain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conf := SentinelOneConfig{
		Domain:              "example.sentinelone.net/",
		APIKey:              "test-api-key",
		URLs:                "/web/api/v2.1/activities",
		TimeBetweenRequests: 50 * time.Millisecond,
		RetryBaseDelay:      50 * time.Millisecond,
		MaxRetryAttempts:    3,
		ClientOptions: uspclient.ClientOptions{
			TestSinkMode: true,
			OnError:      func(err error) {},
			OnWarning:    func(msg string) {},
			DebugLog:     func(msg string) {},
		},
	}

	adapter, _, err := newSentinelOneAdapter(ctx, conf, &memorySink{})
	require.NoError(t, err)
	defer adapter.Close()

	assert.Equal(t, "https://example.sentinelone.net", adapter.conf.Domain,
		"a bare domain should be prefixed with https:// and the trailing slash stripped")
	assert.Equal(t, "https://example.sentinelone.net", adapter.s1Client.baseURL,
		"the SDK client should be built with the normalized base URL")
}
