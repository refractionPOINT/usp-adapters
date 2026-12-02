package usp_1password

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// These tests run the v3 mode against a mock of the 1Password Events API v3
// that enforces the documented contract
// (https://www.1password.dev/events-api/v3/conventions.md):
//   - POST /v1/oauth/token: form body grant_type=client_credentials, client
//     credentials in HTTP Basic only, returns {access_token, expires_in}.
//   - GET /v3/accounts/{account}/audit-events: bearer token, empty body,
//     unknown / repeated query params, an empty page_token, a page_token
//     sent with time bounds, or a bad max_page_size give 400.
//   - start_time / end_time are EXCLUSIVE bounds on insert_time; results are
//     ordered by insert_time; next_page_token is empty on the last page.
//   - An expired token gives 403 with an empty body; a token without the
//     scope gives 403 with a {code,message} body; 429 carries Retry-After.

const (
	testClientID     = "TESTCLIENTID7Q"
	testClientSecret = "test-client-secret-do-not-log"
	testAccount      = "-"
)

// --- mock Events API v3 -----------------------------------------------------

type mockV3Event struct {
	id     string
	insert time.Time
	raw    string
}

type mockV3 struct {
	mu sync.Mutex

	clientID, clientSecret, account string
	expiresIn                       int
	maxPage                         int // server-side cap on the page size

	events  []mockV3Event            // sorted by insert_time, then id
	queries map[string][]mockV3Event // query id -> snapshot taken when the query started
	nextQ   int

	tokens   map[string]bool // issued token -> expired
	tokenSeq int

	// fault injection
	forbidScope        bool        // events answer 403 with a body
	eventsRateLimited  int         // next N event requests answer 429
	tokenRateLimited   int         // next N token requests answer 429
	retryAfter         string      // Retry-After header value for 429s
	failEventRequest   map[int]int // event request number (1-based) -> status
	failFirstPageToken int         // status for the first request carrying a page_token
	onPageFail         func()      // called when failFirstPageToken fires
	failPageTokenAt    int         // the Nth page_token request (1-based) answers 503
	pageTokenFailed    bool        // failPageTokenAt fired
	failedAtQuery      int         // number of queries started when it fired
	tokenGrantDisabled bool        // the app may not use client credentials
	issueExpired       bool        // issued tokens are already expired
	pageRateLimited    int         // next N page_token requests answer 429
	echoAuth           bool        // events errors echo the Authorization header
	redirect           bool        // events answer 302
	badLocation        string      // events answer 302 with this malformed Location
	cycle              bool        // continuation tokens loop A -> B -> A
	elsewhereHits      int         // requests that followed a redirect
	eventQueries       []string    // raw query of every events request
	unauthorized       []int       // indexes in eventQueries that got a 401

	// observations
	tokenRequests int
	eventRequests int
	queryStarts   []url.Values // query params of every request without page_token
	pageRequests  []url.Values // query params of every request with page_token
	violations    []string     // contract violations by the client
}

func newMockV3() *mockV3 {
	return &mockV3{
		clientID:         testClientID,
		clientSecret:     testClientSecret,
		account:          testAccount,
		expiresIn:        900,
		queries:          map[string][]mockV3Event{},
		tokens:           map[string]bool{},
		failEventRequest: map[int]int{},
	}
}

// addEvents inserts events and keeps the store ordered by insert_time.
func (m *mockV3) addEvents(evs ...mockV3Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, evs...)
	sort.SliceStable(m.events, func(i, j int) bool {
		if m.events[i].insert.Equal(m.events[j].insert) {
			return m.events[i].id < m.events[j].id
		}
		return m.events[i].insert.Before(m.events[j].insert)
	})
}

func (m *mockV3) expireAllTokens() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for tok := range m.tokens {
		m.tokens[tok] = true
	}
}

func (m *mockV3) violate(format string, args ...interface{}) {
	m.violations = append(m.violations, fmt.Sprintf(format, args...))
}

func (m *mockV3) snapshot() (tokenReqs, eventReqs, queryStarts int, violations []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tokenRequests, m.eventRequests, len(m.queryStarts), append([]string(nil), m.violations...)
}

func (m *mockV3) issuedTokens() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []string{}
	for tok := range m.tokens {
		out = append(out, tok)
	}
	return out
}

// matching returns the events strictly after start (exclusive bound).
func (m *mockV3) matching(start, end time.Time) []mockV3Event {
	out := []mockV3Event{}
	for _, e := range m.events {
		if !start.IsZero() && !e.insert.After(start) {
			continue
		}
		if !end.IsZero() && !e.insert.Before(end) {
			continue
		}
		out = append(out, e)
	}
	return out
}

func (m *mockV3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()

	switch {
	case r.URL.Path == v3TokenPath:
		m.serveToken(w, r)
	case r.URL.Path == "/v3/accounts/"+m.account+"/audit-events":
		m.serveEvents(w, r)
	case r.URL.Path == "/elsewhere":
		m.elsewhereHits++
		w.WriteHeader(http.StatusOK)
	default:
		m.violate("unexpected path %s", r.URL.Path)
		writeAPIError(w, http.StatusNotFound, "not_found", "no such path")
	}
}

func (m *mockV3) serveToken(w http.ResponseWriter, r *http.Request) {
	m.tokenRequests++
	if r.Method != http.MethodPost {
		m.violate("token: method %s", r.Method)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if ct := r.Header.Get("Content-Type"); ct != "application/x-www-form-urlencoded" {
		m.violate("token: content-type %q", ct)
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "bad content type")
		return
	}
	body, _ := io.ReadAll(r.Body)
	form, err := url.ParseQuery(string(body))
	if err != nil || form.Get("grant_type") != "client_credentials" {
		m.violate("token: body %q", string(body))
		writeOAuthError(w, http.StatusBadRequest, "unsupported_grant_type", "unsupported grant_type")
		return
	}
	user, pass, hasBasic := r.BasicAuth()
	if form.Has("client_id") || form.Has("client_secret") {
		m.violate("token: credentials sent in the form body")
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "multiple client authentication methods are not allowed")
		return
	}
	if !hasBasic {
		m.violate("token: no Basic credentials")
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "missing client credentials")
		return
	}
	if m.tokenRateLimited > 0 {
		m.tokenRateLimited--
		w.Header().Set("Retry-After", m.retryAfter)
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	if m.tokenGrantDisabled {
		writeOAuthError(w, http.StatusBadRequest, "unauthorized_client", "client is not authorized to use this grant type")
		return
	}
	if user != m.clientID || pass != m.clientSecret {
		w.Header().Set("WWW-Authenticate", `Basic realm="token"`)
		writeOAuthError(w, http.StatusUnauthorized, "invalid_client", "client authentication failed")
		return
	}
	m.tokenSeq++
	tok := fmt.Sprintf("op_o_c_mocktoken%d", m.tokenSeq)
	m.tokens[tok] = m.issueExpired
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"access_token": tok,
		"token_type":   "Bearer",
		"expires_in":   m.expiresIn,
		"scope":        "audit-events.view",
	})
}

var allowedEventParams = map[string]bool{"start_time": true, "end_time": true, "max_page_size": true, "page_token": true}

func (m *mockV3) serveEvents(w http.ResponseWriter, r *http.Request) {
	m.eventRequests++
	n := m.eventRequests
	m.eventQueries = append(m.eventQueries, r.URL.RawQuery)
	if r.Method != http.MethodGet {
		m.violate("events: method %s", r.Method)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if b, _ := io.ReadAll(r.Body); len(b) != 0 {
		m.violate("events: non-empty body")
		writeAPIError(w, http.StatusBadRequest, "invalid_argument", "body must be empty")
		return
	}

	auth := r.Header.Get("Authorization")
	tok := strings.TrimPrefix(auth, "Bearer ")
	expired, known := m.tokens[tok]
	if !strings.HasPrefix(auth, "Bearer ") || !known {
		m.unauthorized = append(m.unauthorized, len(m.eventQueries)-1)
		writeAPIError(w, http.StatusUnauthorized, "unauthenticated", "missing or invalid access token")
		return
	}
	if expired {
		w.WriteHeader(http.StatusForbidden) // empty body
		return
	}
	if m.forbidScope {
		writeAPIError(w, http.StatusForbidden, "permission_denied", "token lacks the audit-events.view scope")
		return
	}
	if m.echoAuth {
		// A misbehaving proxy that echoes request headers in its error.
		writeAPIError(w, http.StatusBadGateway, "internal", "upstream failed for Authorization: "+auth)
		return
	}
	if m.redirect {
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
		return
	}
	if m.badLocation != "" {
		// A malformed Location header: Go quotes it in the request error.
		w.Header()["Location"] = []string{m.badLocation}
		w.WriteHeader(http.StatusFound)
		return
	}

	q := r.URL.Query()
	for k, v := range q {
		if !allowedEventParams[k] {
			m.violate("events: unknown param %s", k)
			writeAPIError(w, http.StatusBadRequest, "invalid_argument", "unknown parameter "+k)
			return
		}
		if len(v) > 1 {
			m.violate("events: repeated param %s", k)
			writeAPIError(w, http.StatusBadRequest, "invalid_argument", "repeated parameter "+k)
			return
		}
	}
	pageSize := 100
	if q.Has("max_page_size") {
		v, err := strconv.Atoi(q.Get("max_page_size"))
		if err != nil || v < 0 || v > 1000 {
			m.violate("events: max_page_size %q", q.Get("max_page_size"))
			writeAPIError(w, http.StatusBadRequest, "invalid_argument", "bad max_page_size")
			return
		}
		if v != 0 {
			pageSize = v
		}
	}
	if m.maxPage > 0 && pageSize > m.maxPage {
		pageSize = m.maxPage
	}

	var qid string
	offset := 0
	if q.Has("page_token") {
		m.pageRequests = append(m.pageRequests, q)
		pt := q.Get("page_token")
		if m.pageRateLimited > 0 {
			m.pageRateLimited--
			w.Header().Set("Retry-After", m.retryAfter)
			writeAPIError(w, http.StatusTooManyRequests, "resource_exhausted", "rate limit exceeded")
			return
		}
		if m.cycle && strings.HasPrefix(pt, "cyc") {
			// A broken server whose continuation tokens loop A -> B -> A.
			next := "cycA"
			if pt == "cycA" {
				next = "cycB"
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"results": []json.RawMessage{}, "next_page_token": next})
			return
		}
		if pt == "" {
			m.violate("events: empty page_token")
			writeAPIError(w, http.StatusBadRequest, "invalid_argument", "page_token must not be empty")
			return
		}
		if q.Has("start_time") || q.Has("end_time") {
			m.violate("events: page_token with time bounds")
			writeAPIError(w, http.StatusBadRequest, "invalid_argument", "time bounds with page_token")
			return
		}
		dec, err := base64.RawURLEncoding.DecodeString(pt)
		parts := strings.SplitN(string(dec), "|", 3)
		if err != nil || len(parts) != 3 {
			m.violate("events: bad page_token %q", pt)
			writeAPIError(w, http.StatusBadRequest, "invalid_argument", "bad page_token")
			return
		}
		qid = parts[0]
		offset, _ = strconv.Atoi(parts[1])
		pageSize, _ = strconv.Atoi(parts[2])
		if _, ok := m.queries[qid]; !ok {
			m.violate("events: unknown query in page_token")
			writeAPIError(w, http.StatusBadRequest, "invalid_argument", "bad page_token")
			return
		}
	} else {
		m.queryStarts = append(m.queryStarts, q)
		var start, end time.Time
		for name, dst := range map[string]*time.Time{"start_time": &start, "end_time": &end} {
			if !q.Has(name) {
				continue
			}
			t, err := time.Parse(time.RFC3339Nano, q.Get(name))
			if err != nil {
				m.violate("events: bad %s %q", name, q.Get(name))
				writeAPIError(w, http.StatusBadRequest, "invalid_argument", "bad "+name)
				return
			}
			*dst = t
		}
		if !start.IsZero() && !end.IsZero() && !start.Before(end) {
			writeAPIError(w, http.StatusBadRequest, "invalid_argument", "start_time must be before end_time")
			return
		}
		m.nextQ++
		qid = strconv.Itoa(m.nextQ)
		m.queries[qid] = m.matching(start, end)
		if m.cycle {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"results": []json.RawMessage{}, "next_page_token": "cycA"})
			return
		}
	}

	if m.eventsRateLimited > 0 {
		m.eventsRateLimited--
		w.Header().Set("Retry-After", m.retryAfter)
		writeAPIError(w, http.StatusTooManyRequests, "resource_exhausted", "rate limit exceeded")
		return
	}
	if st, ok := m.failEventRequest[n]; ok {
		writeAPIError(w, st, "internal", "injected failure")
		return
	}
	if m.failPageTokenAt != 0 && q.Has("page_token") && len(m.pageRequests) == m.failPageTokenAt {
		m.pageTokenFailed = true
		writeAPIError(w, http.StatusServiceUnavailable, "unavailable", "injected failure")
		return
	}
	if m.failFirstPageToken != 0 && q.Has("page_token") {
		st := m.failFirstPageToken
		m.failFirstPageToken = 0
		m.failedAtQuery = len(m.queryStarts)
		if m.onPageFail != nil {
			m.onPageFail()
		}
		writeAPIError(w, st, "internal", "injected failure")
		return
	}

	snap := m.queries[qid]
	end := offset + pageSize
	if end > len(snap) {
		end = len(snap)
	}
	results := []json.RawMessage{}
	for _, e := range snap[offset:end] {
		results = append(results, json.RawMessage(e.raw))
	}
	next := ""
	if end < len(snap) {
		next = base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf("%s|%d|%d", qid, end, pageSize)))
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"results":         results,
		"next_page_token": next,
	})
}

func writeAPIError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": msg})
}

func writeOAuthError(w http.ResponseWriter, status int, code, desc string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "error_description": desc})
}

// v3Event builds a realistic v3 AuditEvent (nested actor, targets, outcome,
// context with numbers and nulls).
func v3Event(id string, create, insert time.Time) mockV3Event {
	raw := fmt.Sprintf(`{"id":%q,"create_time":%q,"insert_time":%q,`+
		`"category":"sign-in","action":"sign-in.evaluate",`+
		`"actor":{"type":"user","id":"UQ4ZQ3PFOVGYFLGVDF6BZXQK3E","name":"Wendy Appleseed","email":"wendy@example.com","linked_account":null},`+
		`"targets":[{"type":"sign-in","id":"","sign_in":{"stage":"credentials"}}],`+
		`"outcome":{"result":"failure","reason":"invalid-credentials"},`+
		`"diff":null,"correlation_id":null,`+
		`"context":{"account":{"id":"VZSYVT2LGHTBWBQGUJAIZVRABM","name":"Example"},"origin":"password_manager",`+
		`"location":{"ip_address":"192.0.2.10","city":"Toronto","region_code":"CA","latitude":43.6532,"longitude":-79.3832},`+
		`"client":{"name":"1Password for Web","version":"20254"},"os":{"name":"MacOSX","version":"15.1"},"user_agent":"Mozilla/5.0"}}`,
		id, create.UTC().Format(time.RFC3339Nano), insert.UTC().Format(time.RFC3339Nano))
	return mockV3Event{id: id, insert: insert, raw: raw}
}

// --- adapter harness ---------------------------------------------------------

type logRecorder struct {
	mu       sync.Mutex
	t        *testing.T
	errors   []string
	warnings []string
	debug    []string
	waits    []time.Duration
}

func (l *logRecorder) options() uspclient.ClientOptions {
	return uspclient.ClientOptions{
		DebugLog: func(s string) {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.t.Logf("debug: %s", s)
			l.debug = append(l.debug, s)
		},
		OnError: func(e error) {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.t.Logf("error: %v", e)
			l.errors = append(l.errors, e.Error())
		},
		OnWarning: func(s string) {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.t.Logf("warning: %s", s)
			l.warnings = append(l.warnings, s)
		},
	}
}

func (l *logRecorder) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append(append(append([]string(nil), l.errors...), l.warnings...), l.debug...)
}

func (l *logRecorder) errorCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.errors)
}

func (l *logRecorder) recordedWaits() []time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]time.Duration(nil), l.waits...)
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type v3Harness struct {
	t     *testing.T
	mock  *mockV3
	srv   *httptest.Server
	a     *OnePasswordAdapter
	sink  *captureSink
	logs  *logRecorder
	clock *fakeClock
}

// startV3 runs the v3 poller against the mock over TLS, with a fake clock, a
// 5ms poll interval and waits that are recorded instead of slept.
func startV3(t *testing.T, mock *mockV3, tweak func(*OnePasswordAdapter)) *v3Harness {
	t.Helper()
	srv := httptest.NewTLSServer(mock)
	t.Cleanup(srv.Close)

	h := &v3Harness{
		t:     t,
		mock:  mock,
		srv:   srv,
		sink:  &captureSink{},
		logs:  &logRecorder{t: t},
		clock: &fakeClock{t: time.Date(2026, 11, 15, 18, 0, 0, 0, time.UTC)},
	}
	conf := OnePasswordConfig{
		ClientOptions: h.logs.options(),
		Endpoint:      srv.URL,
		ClientID:      testClientID,
		ClientSecret:  testClientSecret,
	}
	mode, err := conf.mode()
	require.NoError(t, err)
	require.Equal(t, modeV3, mode)

	a := newAdapter(conf, mode)
	require.NoError(t, a.resolveEndpoint())
	require.Equal(t, srv.URL, a.endpoint)
	a.uspClient = h.sink
	a.httpClient = srv.Client()
	a.pollInterval = 5 * time.Millisecond
	a.v3.pageDelay = 0
	a.v3.now = h.clock.Now
	a.v3.wait = func(ctx context.Context, d time.Duration) bool {
		h.logs.mu.Lock()
		h.logs.waits = append(h.logs.waits, d)
		h.logs.mu.Unlock()
		return ctx.Err() != nil
	}
	if tweak != nil {
		tweak(a)
	}
	h.a = a
	a.start()
	t.Cleanup(h.stop)
	return h
}

func (h *v3Harness) stop() {
	if !h.a.doStop.IsSet() {
		h.a.stop()
		h.assertNoSecretsLogged()
	}
}

// at returns a time relative to the adapter's start ("now").
func (h *v3Harness) at(d time.Duration) time.Time { return h.clock.Now().Add(d) }

// waitQueries waits until n more queries (requests without page_token) have
// started, i.e. at least n-1 full polls have completed since the call.
func (h *v3Harness) waitQueries(n int) {
	h.t.Helper()
	_, _, base, _ := h.mock.snapshot()
	waitFor(h.t, func() bool {
		_, _, q, _ := h.mock.snapshot()
		return q >= base+n
	}, 5*time.Second, fmt.Sprintf("%d more queries", n))
}

func (h *v3Harness) shippedIDs() map[string]int {
	out := map[string]int{}
	for _, m := range h.sink.snapshot() {
		id, _ := utils.Dict(m.JsonPayload).GetString("id")
		out[id]++
	}
	return out
}

func (h *v3Harness) assertNoViolations() {
	h.t.Helper()
	_, _, _, v := h.mock.snapshot()
	assert.Empty(h.t, v, "client violated the API contract")
}

func (h *v3Harness) assertNoSecretsLogged() {
	h.t.Helper()
	secrets := append([]string{testClientSecret, base64.StdEncoding.EncodeToString([]byte(testClientID + ":" + testClientSecret))}, h.mock.issuedTokens()...)
	for _, line := range h.logs.all() {
		for _, s := range secrets {
			assert.NotContains(h.t, line, s, "a secret or token leaked into the logs")
		}
	}
}

func assertExactlyOnce(t *testing.T, got map[string]int, ids ...string) {
	t.Helper()
	assert.Len(t, got, len(ids), "unexpected set of shipped ids: %v", got)
	for _, id := range ids {
		assert.Equalf(t, 1, got[id], "id %s shipped %d times", id, got[id])
	}
}

// --- config -------------------------------------------------------------------

func TestV3Config_ValidationMatrix(t *testing.T) {
	co := uspclient.ClientOptions{
		Identity: uspclient.Identity{Oid: "00000000-0000-0000-0000-000000000000", InstallationKey: "k"},
		Platform: "json",
	}
	cases := []struct {
		name    string
		conf    OnePasswordConfig
		mode    apiMode
		wantErr string
	}{
		{"legacy token", OnePasswordConfig{Token: "t", Endpoint: "business"}, modeLegacy, ""},
		{"legacy https endpoint", OnePasswordConfig{Token: "t", Endpoint: "https://events.example.test"}, modeLegacy, ""},
		{"v3 creds", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "eu"}, modeV3, ""},
		{"v3 account dash", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "ca", Account: "-"}, modeV3, ""},
		{"v3 account id", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "enterprise", Account: "VZSYVT2LGHTBWBQGUJAIZVRABM"}, modeV3, ""},
		{"both token and creds", OnePasswordConfig{Token: "t", ClientID: "id", ClientSecret: "s", Endpoint: "business"}, 0, "set either token (legacy Events API) or client_id/client_secret (Events API v3), not both"},
		{"token and client_id only", OnePasswordConfig{Token: "t", ClientID: "id", Endpoint: "business"}, 0, "not both"},
		{"client_id only", OnePasswordConfig{ClientID: "id", Endpoint: "business"}, 0, "missing client_secret"},
		{"client_secret only", OnePasswordConfig{ClientSecret: "s", Endpoint: "business"}, 0, "missing client_id"},
		{"no credentials", OnePasswordConfig{Endpoint: "business"}, 0, "missing credentials"},
		{"account without creds", OnePasswordConfig{Token: "t", Account: "ABC", Endpoint: "business"}, 0, "account is only used with client_id/client_secret"},
		{"account path traversal", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Account: "../x", Endpoint: "business"}, 0, "invalid account"},
		{"account slash", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Account: "a/b", Endpoint: "business"}, 0, "invalid account"},
		{"account space", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Account: "a b", Endpoint: "business"}, 0, "invalid account"},
		{"account escaped", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Account: "a%2Fb", Endpoint: "business"}, 0, "invalid account"},
		{"account query", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Account: "a?x=1", Endpoint: "business"}, 0, "invalid account"},
		{"v3 missing endpoint", OnePasswordConfig{ClientID: "id", ClientSecret: "s"}, 0, "missing endpoint"},
		{"legacy missing endpoint", OnePasswordConfig{Token: "t"}, 0, "missing endpoint"},
		{"v3 bad endpoint", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "http://api.1password.com"}, 0, "invalid endpoint"},
		{"legacy bad endpoint", OnePasswordConfig{Token: "t", Endpoint: "mars"}, 0, "invalid endpoint"},
		{"v3 endpoint without host", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "https://"}, 0, "invalid endpoint"},
		{"v3 endpoint with query", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "https://op.example.test/?x=1"}, 0, "invalid endpoint"},
		{"v3 endpoint with fragment", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "https://op.example.test/#x"}, 0, "invalid endpoint"},
		{"v3 endpoint with userinfo", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "https://u:p@op.example.test"}, 0, "invalid endpoint"},
		{"v3 endpoint with path", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "https://op.example.test/prefix"}, modeV3, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.conf.ClientOptions = co
			err := c.conf.Validate()
			if c.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), c.wantErr)
				return
			}
			require.NoError(t, err)
			mode, err := c.conf.mode()
			require.NoError(t, err)
			assert.Equal(t, c.mode, mode)
		})
	}

	// Validate still checks client_options first.
	bad := OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "business"}
	err := bad.Validate()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "client_options")
}

func TestV3Config_YAMLAndJSONKeys(t *testing.T) {
	var conf OnePasswordConfig
	require.NoError(t, json.Unmarshal([]byte(`{"client_id":"id","client_secret":"s","account":"ABC","endpoint":"eu"}`), &conf))
	assert.Equal(t, "id", conf.ClientID)
	assert.Equal(t, "s", conf.ClientSecret)
	assert.Equal(t, "ABC", conf.Account)
	assert.Equal(t, "ABC", conf.account())
	assert.Equal(t, "-", (&OnePasswordConfig{}).account())

	var fromYAML OnePasswordConfig
	require.NoError(t, yaml.Unmarshal([]byte("client_id: id\nclient_secret: s\naccount: ABC\nendpoint: eu\n"), &fromYAML))
	assert.Equal(t, conf.ClientID, fromYAML.ClientID)
	assert.Equal(t, conf.ClientSecret, fromYAML.ClientSecret)
	assert.Equal(t, conf.Account, fromYAML.Account)
	assert.Equal(t, "eu", fromYAML.Endpoint)
}

func TestV3_ConstructorRejectsConflictingCredentials(t *testing.T) {
	_, _, err := NewOnePasswordpAdapter(t.Context(), OnePasswordConfig{Token: "t", ClientID: "id", ClientSecret: "s", Endpoint: "business"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not both")
}

// A config with no credential key at all (an empty legacy token) started and
// polled before v3 existed; it must still start in legacy mode, while
// Validate() keeps refusing it.
func TestLaunchMode_EmptyLegacyTokenStillStarts(t *testing.T) {
	empty := OnePasswordConfig{
		ClientOptions: uspclient.ClientOptions{
			Identity: uspclient.Identity{Oid: "00000000-0000-0000-0000-000000000000", InstallationKey: "k"},
			Platform: "json",
		},
		Endpoint: "business",
	}
	mode, err := empty.launchMode()
	require.NoError(t, err)
	assert.Equal(t, modeLegacy, mode)
	err = empty.Validate()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing credentials")

	// Every other config launches in the mode Validate() selects, and the
	// v3-only mistakes are still refused at launch.
	cases := []struct {
		name    string
		conf    OnePasswordConfig
		mode    apiMode
		wantErr string
	}{
		{"legacy token", OnePasswordConfig{Token: "t", Endpoint: "business"}, modeLegacy, ""},
		{"v3 creds", OnePasswordConfig{ClientID: "id", ClientSecret: "s", Endpoint: "eu"}, modeV3, ""},
		{"both token and creds", OnePasswordConfig{Token: "t", ClientID: "id", ClientSecret: "s"}, 0, "not both"},
		{"client_id only", OnePasswordConfig{ClientID: "id"}, 0, "missing client_secret"},
		{"client_secret only", OnePasswordConfig{ClientSecret: "s"}, 0, "missing client_id"},
		{"account only", OnePasswordConfig{Account: "ABC"}, 0, "account is only used with client_id/client_secret"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mode, err := c.conf.launchMode()
			if c.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), c.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, c.mode, mode)
		})
	}
}

// The constructor itself launches a config with no credentials: it gets past
// the mode selection and stops only at the endpoint check (which runs before
// any USP connection), as it did before the v3 mode existed.
func TestConstructor_EmptyConfigIsNotRefusedForCredentials(t *testing.T) {
	_, _, err := NewOnePasswordpAdapter(t.Context(), OnePasswordConfig{Endpoint: "not-a-region"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not a valid api endpoint")
	assert.NotContains(t, err.Error(), "missing credentials")
}

// The empty-token legacy adapter polls exactly as before: it sends its
// requests and 1Password refuses them.
func TestLegacy_EmptyTokenPollsAndIsRefused(t *testing.T) {
	mock := newMockOnePassword("the-real-token")
	srv := httptest.NewServer(mock)
	defer srv.Close()

	a := newDirectAdapter(t, srv.URL)
	a.conf.Token = ""

	items, cursor, hasMore := a.makeOneRequest(auditURL, "")
	assert.Nil(t, items)
	assert.Empty(t, cursor)
	assert.False(t, hasMore)
	assert.True(t, mock.badAuth, "the request must reach 1Password and be refused")
}

func TestV3_EndpointMapping(t *testing.T) {
	cases := map[string]string{
		"business":                          "https://api.1password.com",
		"enterprise":                        "https://api.ent.1password.com",
		"ca":                                "https://api.1password.ca",
		"eu":                                "https://api.1password.eu",
		"https://events.1password.com":      "https://api.1password.com",
		"https://events.ent.1password.com":  "https://api.ent.1password.com",
		"https://events.1password.ca":       "https://api.1password.ca",
		"https://events.1password.eu/":      "https://api.1password.eu",
		"https://EVENTS.1password.com":      "https://api.1password.com",
		"https://api.1password.com":         "https://api.1password.com",
		"https://op-proxy.example.test/":    "https://op-proxy.example.test",
		"https://op-proxy.example.test/sub": "https://op-proxy.example.test/sub",
	}
	for in, want := range cases {
		a := newAdapter(OnePasswordConfig{Endpoint: in, ClientID: "id", ClientSecret: "s"}, modeV3)
		require.NoError(t, a.resolveEndpoint(), in)
		assert.Equal(t, want, a.endpoint, in)
	}
	a := newAdapter(OnePasswordConfig{Endpoint: "mars", ClientID: "id", ClientSecret: "s"}, modeV3)
	assert.Error(t, a.resolveEndpoint())

	// Legacy mode keeps the events.* hosts and any https URL as given.
	for in, want := range map[string]string{
		"business":                     "https://events.1password.com",
		"eu":                           "https://events.1password.eu",
		"https://events.1password.ca/": "https://events.1password.ca/",
	} {
		a := newAdapter(OnePasswordConfig{Endpoint: in, Token: "t"}, modeLegacy)
		require.NoError(t, a.resolveEndpoint(), in)
		assert.Equal(t, want, a.endpoint, in)
	}
}

// --- polling ------------------------------------------------------------------

func TestV3_DrainsAllPagesVerbatim(t *testing.T) {
	mock := newMockV3()
	// A 1ms lookback keeps later polls from re-reading the whole batch, so
	// the page requests below all belong to the first query.
	h := startV3(t, mock, func(a *OnePasswordAdapter) { a.v3.lookback = time.Millisecond })

	const total = 2500
	ids := make([]string, total)
	evs := make([]mockV3Event, total)
	raws := map[string]string{}
	for i := range evs {
		ids[i] = fmt.Sprintf("EV%05d", i)
		create := h.at(time.Duration(i) * time.Millisecond)
		evs[i] = v3Event(ids[i], create, create.Add(1500*time.Microsecond+time.Duration(i)*time.Nanosecond))
		raws[ids[i]] = evs[i].raw
	}
	mock.addEvents(evs...)

	waitFor(t, func() bool { return h.sink.count() >= total }, 5*time.Second, "all events shipped")
	h.waitQueries(3)
	assertExactlyOnce(t, h.shippedIDs(), ids...)

	for _, m := range h.sink.snapshot() {
		id, _ := utils.Dict(m.JsonPayload).GetString("id")
		got, err := json.Marshal(m.JsonPayload)
		require.NoError(t, err)
		assert.JSONEq(t, raws[id], string(got), "payload must be shipped unmodified")
		ct, _ := utils.Dict(m.JsonPayload).GetString("create_time")
		ts, err := time.Parse(time.RFC3339Nano, ct)
		require.NoError(t, err)
		assert.Equal(t, uint64(ts.UnixMilli()), m.TimestampMs, "TimestampMs comes from create_time")
		assert.Empty(t, m.EventType)
	}

	mock.mu.Lock()
	first := mock.queryStarts[0]
	pages := append([]url.Values(nil), mock.pageRequests...)
	tokenReqs := mock.tokenRequests
	mock.mu.Unlock()

	// First query starts at "now" (the adapter's start), max page size 1000.
	assert.Equal(t, h.clock.Now().UTC().Format(time.RFC3339Nano), first.Get("start_time"))
	assert.Equal(t, "1000", first.Get("max_page_size"))
	assert.False(t, first.Has("end_time"))
	// 2500 events = pages of 1000, 1000, 500: two continuation requests that
	// carry only the page token.
	require.Len(t, pages, 2)
	for _, p := range pages {
		assert.Len(t, p, 1, "continuation must send page_token only: %v", p)
	}
	assert.Equal(t, 1, tokenReqs, "the access token must be cached across requests")
	h.assertNoViolations()
}

func TestV3_CheckpointAdvancesWithFullPrecision(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, func(a *OnePasswordAdapter) { a.v3.lookback = 10 * time.Second })

	last := h.at(time.Hour + 123456789*time.Nanosecond)
	mock.addEvents(v3Event("A", h.at(time.Hour), h.at(time.Hour)), v3Event("B", last, last))
	waitFor(t, func() bool { return h.sink.count() >= 2 }, 5*time.Second, "events shipped")
	h.waitQueries(2)

	mock.mu.Lock()
	lastQuery := mock.queryStarts[len(mock.queryStarts)-1]
	mock.mu.Unlock()
	assert.Equal(t, last.Add(-10*time.Second).UTC().Format(time.RFC3339Nano), lastQuery.Get("start_time"),
		"next query starts lookback before the latest insert_time, at full precision")
	assertExactlyOnce(t, h.shippedIDs(), "A", "B")

	// The dedupe set only keeps ids a later query can still return: once C
	// moves the checkpoint an hour on, A and B are forgotten.
	mock.addEvents(v3Event("C", h.at(2*time.Hour), h.at(2*time.Hour)))
	waitFor(t, func() bool { return h.sink.count() >= 3 }, 5*time.Second, "C shipped")
	h.waitQueries(2)
	h.stop()
	require.NotNil(t, h.a.v3state)
	assert.Equal(t, map[string]time.Time{"id:C": h.at(2 * time.Hour)}, h.a.v3state.seen)
	assertExactlyOnce(t, h.shippedIDs(), "A", "B", "C")
	h.assertNoViolations()
}

func TestV3_TiedInsertTimeAtBoundaryNotLostOrDuplicated(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, nil)

	t1, t2, t3 := h.at(time.Hour), h.at(time.Hour+time.Second), h.at(time.Hour+2*time.Second)
	mock.addEvents(v3Event("A", t1, t1), v3Event("B", t2, t2))
	waitFor(t, func() bool { return h.sink.count() >= 2 }, 5*time.Second, "A and B shipped")
	h.waitQueries(1)

	// C becomes searchable after the poll that already returned B, with the
	// SAME insert_time as the checkpoint. start_time is exclusive, so a
	// query starting exactly at the checkpoint cannot return it.
	mock.addEvents(v3Event("C", t2.Add(-time.Second), t2), v3Event("D", t3, t3))
	mock.mu.Lock()
	naive := mock.matching(t2, time.Time{})
	mock.mu.Unlock()
	for _, e := range naive {
		require.NotEqual(t, "C", e.id, "mock must treat start_time as exclusive")
	}

	waitFor(t, func() bool { return h.sink.count() >= 4 }, 5*time.Second, "C and D shipped")
	h.waitQueries(3)
	assertExactlyOnce(t, h.shippedIDs(), "A", "B", "C", "D")
	h.assertNoViolations()
}

func TestV3_TiesAcrossPagesAllShipped(t *testing.T) {
	mock := newMockV3()
	mock.maxPage = 2
	h := startV3(t, mock, nil)

	tie := h.at(time.Hour)
	ids := []string{"T1", "T2", "T3", "T4", "T5"}
	for _, id := range ids {
		mock.addEvents(v3Event(id, tie, tie))
	}
	waitFor(t, func() bool { return h.sink.count() >= len(ids) }, 5*time.Second, "tied events shipped")
	h.waitQueries(3)
	assertExactlyOnce(t, h.shippedIDs(), ids...)
	h.assertNoViolations()
}

func TestV3_MidQueryFailureRestartsFromCheckpoint(t *testing.T) {
	mock := newMockV3()
	mock.maxPage = 2
	// Page 2 of the query that returns the events fails. Page 1 (P1, P2) has
	// been shipped by then: the adapter only asks for page 2 after shipping it.
	mock.failFirstPageToken = http.StatusInternalServerError
	var shippedAtFailure int
	var sink *captureSink
	mock.onPageFail = func() { shippedAtFailure = sink.count() }
	h := startV3(t, mock, nil)
	sink = h.sink

	ids := []string{"P1", "P2", "P3", "P4", "P5"}
	evs := []mockV3Event{}
	for i, id := range ids {
		ts := h.at(time.Hour + time.Duration(i)*time.Second)
		evs = append(evs, v3Event(id, ts, ts))
	}
	mock.addEvents(evs...)
	waitFor(t, func() bool { return h.sink.count() >= len(ids) }, 5*time.Second, "all events shipped")
	h.waitQueries(2)
	assertExactlyOnce(t, h.shippedIDs(), ids...)

	mock.mu.Lock()
	failedAt := mock.failedAtQuery
	restart := mock.queryStarts[failedAt]
	got := shippedAtFailure
	mock.mu.Unlock()
	assert.Equal(t, 2, got, "page 1 was shipped before page 2 failed")
	assert.Equal(t, h.clock.Now().UTC().Format(time.RFC3339Nano), restart.Get("start_time"),
		"after a failed page the query restarts from the unchanged checkpoint")

	h.logs.mu.Lock()
	warnings := strings.Join(h.logs.warnings, "\n")
	h.logs.mu.Unlock()
	assert.Contains(t, warnings, "500")
	h.assertNoViolations()
}

func TestV3_EventsWithoutIDAreNotReshipped(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, nil)

	t1, t2 := h.at(time.Hour), h.at(time.Hour+time.Second)
	noID := func(action string, ts time.Time) mockV3Event {
		raw := fmt.Sprintf(`{"create_time":%q,"insert_time":%q,"category":"report","action":%q}`,
			ts.UTC().Format(time.RFC3339Nano), ts.UTC().Format(time.RFC3339Nano), action)
		return mockV3Event{id: action, insert: ts, raw: raw}
	}
	mock.addEvents(noID("report.view", t1), noID("report.export", t2))
	waitFor(t, func() bool { return h.sink.count() >= 2 }, 5*time.Second, "events shipped")
	// Both events stay inside the 1 minute lookback of the next queries.
	h.waitQueries(4)
	assert.Equal(t, 2, h.sink.count(), "id-less events must not be shipped again by overlapping queries")
	h.assertNoViolations()
}

func TestV3_DedupeSetCapDuringLongQuery(t *testing.T) {
	mock := newMockV3()
	mock.maxPage = 2
	h := startV3(t, mock, func(a *OnePasswordAdapter) {
		a.v3.maxSeenIDs = 3
		a.v3.lookback = 1500 * time.Millisecond
	})

	ids := []string{}
	evs := []mockV3Event{}
	for i := 0; i < 12; i++ {
		id := fmt.Sprintf("L%02d", i)
		ts := h.at(time.Hour + time.Duration(i)*time.Second)
		ids = append(ids, id)
		evs = append(evs, v3Event(id, ts, ts))
	}
	mock.addEvents(evs...)
	waitFor(t, func() bool { return h.sink.count() >= len(ids) }, 5*time.Second, "all shipped")
	h.waitQueries(3)
	assertExactlyOnce(t, h.shippedIDs(), ids...)
	h.stop()
	// Only ids a later query can return (inside the lookback) are kept.
	assert.Len(t, h.a.v3state.seen, 2)
	h.assertNoViolations()
}

// TestHTTPClientStaysOnHTTP1 checks that the adapter's client talks HTTP/1.1
// to a server that prefers HTTP/2, even after the default transport (whose
// TLS config the client clones) has set up HTTP/2.
func TestHTTPClientStaysOnHTTP1(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.Proto)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	// Initialise the default transport's HTTP/2 support. The request itself
	// fails on the test certificate, which does not matter here.
	if resp, err := http.DefaultClient.Get(srv.URL); err == nil {
		resp.Body.Close()
	}

	c := newHTTPClient()
	tr := c.Transport.(*http.Transport)
	require.NotNil(t, tr.Proxy, "HTTPS_PROXY / NO_PROXY must be honoured")
	tr.TLSClientConfig.RootCAs = srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	resp, err := c.Get(srv.URL)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	assert.Equal(t, "HTTP/1.1", string(body))
	assert.Equal(t, "HTTP/1.1", resp.Proto)
}

// --- auth -----------------------------------------------------------------------

func TestV3_ExpiredTokenGets403EmptyBodyAndIsRenewed(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, nil)

	mock.addEvents(v3Event("A", h.at(time.Hour), h.at(time.Hour)))
	waitFor(t, func() bool { return h.sink.count() >= 1 }, 5*time.Second, "A shipped")

	mock.expireAllTokens()
	b := h.at(time.Hour + time.Second)
	mock.addEvents(v3Event("B", b, b))
	waitFor(t, func() bool { return h.sink.count() >= 2 }, 5*time.Second, "B shipped after renewal")
	h.waitQueries(2)

	tokenReqs, _, _, _ := mock.snapshot()
	assert.Equal(t, 2, tokenReqs, "one new token after the 403")
	assert.Zero(t, h.logs.errorCount(), "a renewed token is not an error")
	assertExactlyOnce(t, h.shippedIDs(), "A", "B")
	h.assertNoViolations()
}

func TestV3_TokenRenewedBeforeExpiry(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, nil)

	h.waitQueries(2)
	tokenReqs, _, _, _ := mock.snapshot()
	require.Equal(t, 1, tokenReqs)

	// 900s lifetime, renewed 60s before it ends.
	h.clock.Advance(839 * time.Second)
	h.waitQueries(2)
	tokenReqs, _, _, _ = mock.snapshot()
	assert.Equal(t, 1, tokenReqs, "token still fresh")

	h.clock.Advance(2 * time.Second)
	h.waitQueries(2)
	tokenReqs, _, _, _ = mock.snapshot()
	assert.Equal(t, 2, tokenReqs, "token renewed within the margin")
	assert.Zero(t, h.logs.errorCount())
	h.assertNoViolations()
}

func TestV3_401OnEventsRenewsTokenAndRetriesOnce(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, nil)
	mock.addEvents(v3Event("A", h.at(time.Hour), h.at(time.Hour)))
	waitFor(t, func() bool { return h.sink.count() >= 1 }, 5*time.Second, "A shipped")

	// Forget every issued token: the server now answers 401.
	mock.mu.Lock()
	mock.tokens = map[string]bool{}
	mock.mu.Unlock()
	b := h.at(time.Hour + time.Second)
	mock.addEvents(v3Event("B", b, b))
	waitFor(t, func() bool { return h.sink.count() >= 2 }, 5*time.Second, "B shipped")
	assert.Zero(t, h.logs.errorCount())

	mock.mu.Lock()
	defer mock.mu.Unlock()
	assert.Equal(t, 2, mock.tokenRequests, "exactly one new token after the 401")
	// Exactly one 401, immediately followed by the same request.
	require.Len(t, mock.unauthorized, 1)
	i := mock.unauthorized[0]
	require.Greater(t, len(mock.eventQueries), i+1)
	assert.Equal(t, mock.eventQueries[i], mock.eventQueries[i+1], "the 401'd request is retried as is")
	assert.Empty(t, mock.violations)
}

func TestV3_429OnContinuationRetriesSamePage(t *testing.T) {
	mock := newMockV3()
	mock.maxPage = 1
	mock.retryAfter = "5"
	mock.pageRateLimited = 1
	h := startV3(t, mock, nil)

	a1, a2 := h.at(time.Hour), h.at(time.Hour+time.Second)
	mock.addEvents(v3Event("A1", a1, a1), v3Event("A2", a2, a2))
	waitFor(t, func() bool { return h.sink.count() >= 2 }, 5*time.Second, "both shipped")
	h.waitQueries(2)
	assertExactlyOnce(t, h.shippedIDs(), "A1", "A2")

	mock.mu.Lock()
	pages := append([]url.Values(nil), mock.pageRequests...)
	mock.mu.Unlock()
	require.GreaterOrEqual(t, len(pages), 2)
	assert.Equal(t, pages[0].Get("page_token"), pages[1].Get("page_token"), "the rate limited page is requested again")
	assert.Contains(t, h.logs.recordedWaits(), 5*time.Second)
	h.assertNoViolations()
}

func TestV3_CloseDuringRateLimitWaitIsPrompt(t *testing.T) {
	mock := newMockV3()
	mock.retryAfter = "3600"
	mock.eventsRateLimited = 1000
	h := startV3(t, mock, func(a *OnePasswordAdapter) { a.v3.wait = sleepCtx })
	waitFor(t, func() bool { _, n, _, _ := mock.snapshot(); return n >= 1 }, 5*time.Second, "first request")

	done := make(chan struct{})
	go func() { h.stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not interrupt a one hour Retry-After wait")
	}
}

func TestV3_UpstreamErrorEchoingCredentialsIsRedacted(t *testing.T) {
	mock := newMockV3()
	mock.echoAuth = true
	h := startV3(t, mock, nil)
	waitFor(t, func() bool {
		h.logs.mu.Lock()
		defer h.logs.mu.Unlock()
		return len(h.logs.warnings) >= 1
	}, 5*time.Second, "warning")
	h.stop() // asserts no secret or issued token in any log line
	h.logs.mu.Lock()
	defer h.logs.mu.Unlock()
	assert.Contains(t, h.logs.warnings[0], "502 Bad Gateway")
	assert.Contains(t, h.logs.warnings[0], "internal", "the machine-readable code is logged")
	assert.NotContains(t, h.logs.warnings[0], "Authorization", "upstream free text is never logged")
}

func TestV3_ErrorTextNeverIncludesUpstreamFreeText(t *testing.T) {
	// A secret whose Basic value contains "/", which JSON encoders may
	// escape as "\/" or "/". "???" on a 3-byte boundary encodes as "Pz8/".
	secret := "S3cr3t???Value"
	basic := base64.StdEncoding.EncodeToString([]byte(testClientID + ":" + secret))
	require.Contains(t, basic, "/")
	bs := `\`

	bodies := map[string]string{
		"structured, plain":        `{"code":"internal","message":"echo Basic ` + basic + `"}`,
		"structured, escaped once": `{"code":"internal","message":"echo Basic ` + strings.ReplaceAll(basic, "/", bs+"/") + `"}`,
		// Already escaped text inside the message survives one JSON decode.
		"structured, escaped twice": `{"code":"internal","message":"echo Basic ` + strings.ReplaceAll(basic, "/", bs+bs+"u002f") + `"}`,
		"oauth":                     `{"error":"invalid_client","error_description":"Basic ` + basic + `"}`,
	}
	for name, body := range bodies {
		out := describeAPIError([]byte(body))
		if strings.HasPrefix(body, `{"error"`) {
			out = describeOAuthError([]byte(body))
		}
		assert.NotContains(t, out, "Basic", name)
		assert.NotContains(t, out, secret[:4], name)
		assert.Regexp(t, `^[a-z_]+$`, out, name)
	}

	// A code that is not a plain identifier is not logged either.
	for _, body := range []string{
		`{"code":"Basic ` + basic + `"}`,
		`{"error":"x y"}`,
		// Shaped like a code but not a documented one: could be echoed data.
		`{"code":"customer_data_here","error":"customer_data_here"}`,
		`{"echo":{"Authorization":"Basic ` + strings.ReplaceAll(basic, "/", bs+"/") + `"}}`,
		`<html>502 Bad Gateway Basic ` + basic + `</html>`,
	} {
		for _, out := range []string{describeAPIError([]byte(body)), describeOAuthError([]byte(body))} {
			assert.NotContains(t, out, "Basic", body)
			assert.Contains(t, out, "not logged", body)
		}
	}
	assert.Equal(t, "(empty body)", describeAPIError(nil))
	assert.Equal(t, "permission_denied", describeAPIError([]byte(`{"code":"permission_denied","message":"token lacks the audit-events.view scope"}`)))

	// The logged status never carries the server's reason phrase.
	assert.Equal(t, "502 Bad Gateway", statusText(http.StatusBadGateway))
}

func TestV3_RedactLongestSecretFirst(t *testing.T) {
	a := newAdapter(OnePasswordConfig{ClientID: testClientID, ClientSecret: "s3cret"}, modeV3)
	p := newV3Poller(a, t.Context())
	p.issued = []string{"op_o_c_ABC", "op_o_c_ABCDEF"}
	p.accessToken = "op_o_c_ABC"
	assert.Equal(t, "x [REDACTED] y [REDACTED]", p.redact("x op_o_c_ABCDEF y op_o_c_ABC"))
}

func TestV3_UndatedEventSurvivesMidQueryPrune(t *testing.T) {
	mock := newMockV3()
	mock.maxPage = 2
	// Page 3 of the first query fails, so the query restarts after the cap
	// prune that ran after page 2.
	mock.failPageTokenAt = 2
	h := startV3(t, mock, func(a *OnePasswordAdapter) { a.v3.maxSeenIDs = 2 })

	// Page 1: A, B. Page 2: M (no insert_time; the mock files it two hours
	// later) and N one second after it. Page 3: O. The cap prune after page
	// 2 forgets everything older than N - 1m; M's id must not depend on that
	// prune, so the restarted query does not ship M again. (A and B may ship
	// twice: that is the documented cost of the cap when a query fails part
	// way.)
	t0 := h.at(time.Hour)
	mAt := t0.Add(2 * time.Hour)
	nAt := mAt.Add(time.Second)
	oAt := nAt.Add(time.Second)
	undated := mockV3Event{id: "M", insert: mAt, raw: fmt.Sprintf(`{"id":"M","create_time":%q,"category":"report","action":"report.view"}`, mAt.UTC().Format(time.RFC3339Nano))}
	mock.addEvents(v3Event("A", t0, t0), v3Event("B", t0.Add(time.Second), t0.Add(time.Second)), undated, v3Event("N", nAt, nAt), v3Event("O", oAt, oAt))
	waitFor(t, func() bool { return h.shippedIDs()["O"] >= 1 }, 5*time.Second, "O shipped")
	h.waitQueries(3)
	mock.mu.Lock()
	fired := mock.pageTokenFailed
	restart := mock.queryStarts[1].Get("start_time")
	mock.mu.Unlock()
	require.True(t, fired, "page 3 of the first query must have failed")
	assert.Equal(t, h.clock.Now().UTC().Format(time.RFC3339Nano), restart, "the failed query restarts from the unchanged checkpoint")
	got := h.shippedIDs()
	for _, id := range []string{"M", "N", "O"} {
		assert.Equalf(t, 1, got[id], "%s shipped %d times", id, got[id])
	}
	h.assertNoViolations()
}

func TestV3_UndatedEventAcrossChangingReplays(t *testing.T) {
	mock := newMockV3()
	mock.maxPage = 2
	h := startV3(t, mock, func(a *OnePasswordAdapter) { a.v3.maxSeenIDs = 2 })

	// Query 1 returns A and the undated M (filed by the mock two hours on).
	t0 := h.at(time.Hour)
	mAt := t0.Add(2 * time.Hour)
	undated := mockV3Event{id: "M", insert: mAt, raw: fmt.Sprintf(`{"id":"M","create_time":%q,"category":"report","action":"report.view"}`, mAt.UTC().Format(time.RFC3339Nano))}
	mock.addEvents(v3Event("A", t0, t0), undated)
	waitFor(t, func() bool { return h.sink.count() >= 2 }, 5*time.Second, "A and M shipped")
	h.waitQueries(1)

	// A replay whose first page changes: B (well after A, before M) joins A
	// on page 1 and the cap prune runs before page 2 returns M again.
	b := t0.Add(time.Hour)
	mock.addEvents(v3Event("B", b, b))
	waitFor(t, func() bool { return h.sink.count() >= 3 }, 5*time.Second, "B shipped")
	h.waitQueries(3)
	assertExactlyOnce(t, h.shippedIDs(), "A", "M", "B")
	h.assertNoViolations()
}

func TestV3_UndatedOverflowIsReported(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, func(a *OnePasswordAdapter) { a.v3.maxUndated = 2 })
	for i := 0; i < 3; i++ {
		at := h.at(time.Hour + time.Duration(i)*time.Second)
		id := fmt.Sprintf("U%d", i)
		mock.addEvents(mockV3Event{id: id, insert: at, raw: fmt.Sprintf(`{"id":%q,"category":"report","action":"report.view"}`, id)})
	}
	waitFor(t, func() bool {
		h.logs.mu.Lock()
		defer h.logs.mu.Unlock()
		return strings.Contains(strings.Join(h.logs.warnings, "\n"), "without insert_time")
	}, 5*time.Second, "overflow warning")
	h.stop()
	assert.Len(t, h.a.v3state.undated.order, 2)
	// Undated events never move the checkpoint.
	assert.Equal(t, h.clock.Now(), h.a.v3state.checkpoint)
	// At most one overflow warning per query, with the eviction count.
	_, _, queries, _ := mock.snapshot()
	h.logs.mu.Lock()
	overflow := 0
	for _, w := range h.logs.warnings {
		if strings.Contains(w, "without insert_time") {
			overflow++
			// Once over the cap every replay evicts again (documented), so
			// the count varies per query.
			assert.Regexp(t, `forgot the \d+ oldest`, w)
		}
	}
	h.logs.mu.Unlock()
	assert.LessOrEqual(t, overflow, queries)
}

func TestV3_UndatedEventNotReshippedAfterCheckpointJump(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, nil)

	// N has no insert_time in its payload; the mock still files it at
	// T+59m30s, so queries keep returning it until start_time passes that.
	t0 := h.at(time.Hour)
	nAt := t0.Add(59*time.Minute + 30*time.Second)
	undated := mockV3Event{id: "N", insert: nAt, raw: fmt.Sprintf(`{"id":"N","create_time":%q,"category":"report","action":"report.view"}`, nAt.UTC().Format(time.RFC3339Nano))}
	mock.addEvents(v3Event("A", t0, t0), undated)
	waitFor(t, func() bool { return h.sink.count() >= 2 }, 5*time.Second, "A and N shipped")
	h.waitQueries(1)

	// C moves the checkpoint an hour on; the next query starts at
	// T+59m (1 minute lookback) and still returns N.
	c := t0.Add(time.Hour)
	mock.addEvents(v3Event("C", c, c))
	waitFor(t, func() bool { return h.sink.count() >= 3 }, 5*time.Second, "C shipped")
	h.waitQueries(3)
	assertExactlyOnce(t, h.shippedIDs(), "A", "N", "C")
	h.assertNoViolations()
}

func TestV3_TransportErrorsAreCategorised(t *testing.T) {
	mock := newMockV3()
	mock.badLocation = "http://[::1%zzLEAKMARKER/"
	h := startV3(t, mock, nil)
	waitFor(t, func() bool {
		h.logs.mu.Lock()
		defer h.logs.mu.Unlock()
		return len(h.logs.warnings) >= 1
	}, 5*time.Second, "warning")
	h.stop()
	lines := h.logs.all()
	for _, line := range lines {
		assert.NotContains(t, line, "LEAKMARKER", "server-controlled text from a request error was logged")
	}
	assert.Contains(t, strings.Join(lines, "\n"), "request failed: ")

	assert.Equal(t, "timeout", transportError(context.DeadlineExceeded))
	assert.Equal(t, "DNS lookup failed", transportError(&url.Error{Op: "Get", URL: "https://x", Err: &net.DNSError{Name: "x"}}))
	assert.Contains(t, transportError(fmt.Errorf("%w (over 5 bytes)", errBodyTooLarge)), "too large")
	assert.Equal(t, "request error (details not logged)", transportError(fmt.Errorf("failed to parse Location header %q", "secret")))
}

func TestV3_EventLosingInsertTimeOnReplayNotReshipped(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, nil)
	at := h.at(time.Hour)
	// First served with insert_time...
	mock.addEvents(v3Event("X", at, at))
	waitFor(t, func() bool { return h.sink.count() >= 1 }, 5*time.Second, "X shipped")
	h.waitQueries(1)
	// ...then without it, and the checkpoint jumps far enough to prune
	// X's dated entry while the mock keeps returning the undated replay.
	mock.mu.Lock()
	mock.events = nil
	mock.mu.Unlock()
	later := at.Add(2 * time.Hour)
	mock.addEvents(
		mockV3Event{id: "X", insert: later.Add(time.Second), raw: fmt.Sprintf(`{"id":"X","create_time":%q,"category":"report","action":"report.view"}`, at.UTC().Format(time.RFC3339Nano))},
		v3Event("Y", later, later),
	)
	waitFor(t, func() bool { return h.shippedIDs()["Y"] >= 1 }, 5*time.Second, "Y shipped")
	h.waitQueries(3)
	assertExactlyOnce(t, h.shippedIDs(), "X", "Y")
}

func TestV3_EventGainingInsertTimeOnReplayNotReshipped(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, nil)
	at := h.at(time.Hour)
	// First served without insert_time...
	mock.addEvents(mockV3Event{id: "X", insert: at, raw: fmt.Sprintf(`{"id":"X","create_time":%q,"category":"report","action":"report.view"}`, at.UTC().Format(time.RFC3339Nano))})
	waitFor(t, func() bool { return h.sink.count() >= 1 }, 5*time.Second, "X shipped")
	h.waitQueries(1)
	// ...then with it.
	mock.mu.Lock()
	mock.events = nil
	mock.mu.Unlock()
	mock.addEvents(v3Event("X", at, at))
	h.waitQueries(3)
	assertExactlyOnce(t, h.shippedIDs(), "X")
}

func TestV3_RedirectsAreNotFollowed(t *testing.T) {
	mock := newMockV3()
	mock.redirect = true
	h := startV3(t, mock, nil)
	waitFor(t, func() bool {
		h.logs.mu.Lock()
		defer h.logs.mu.Unlock()
		return len(h.logs.warnings) >= 1
	}, 5*time.Second, "warning")
	h.stop()
	mock.mu.Lock()
	defer mock.mu.Unlock()
	assert.Zero(t, mock.elsewhereHits, "the bearer token must not follow a redirect")
	assert.Contains(t, h.logs.warnings[0], "302")
}

func TestV3_PageTokenCycleEndsTheQuery(t *testing.T) {
	mock := newMockV3()
	mock.cycle = true
	h := startV3(t, mock, nil)
	// Each query: start -> cycA -> cycB -> cycA (cycle detected). Several
	// queries starting proves the poller is not stuck inside one.
	h.waitQueries(3)
	h.logs.mu.Lock()
	warnings := strings.Join(h.logs.warnings, "\n")
	h.logs.mu.Unlock()
	assert.Contains(t, warnings, "repeated within one query")
	mock.mu.Lock()
	defer mock.mu.Unlock()
	assert.LessOrEqual(t, len(mock.pageRequests), 2*len(mock.queryStarts))
}

func TestV3_NumbersTheExactDecoderRejectsStillShip(t *testing.T) {
	mock := newMockV3()
	h := startV3(t, mock, nil)
	ts := h.at(time.Hour)
	raw := fmt.Sprintf(`{"id":"N1","create_time":%q,"insert_time":%q,"category":"report","action":"report.view","context":{"location":{"latitude":1e-07,"longitude":-79.5}},"big":123456789012345678901234567890}`,
		ts.UTC().Format(time.RFC3339Nano), ts.UTC().Format(time.RFC3339Nano))
	mock.addEvents(mockV3Event{id: "N1", insert: ts, raw: raw})
	waitFor(t, func() bool { return h.sink.count() >= 1 }, 5*time.Second, "N1 shipped")
	h.waitQueries(2)
	assertExactlyOnce(t, h.shippedIDs(), "N1")
	m := h.sink.snapshot()[0]
	assert.Equal(t, uint64(ts.UnixMilli()), m.TimestampMs)
	lat := utils.Dict(m.JsonPayload).FindOpaque("context/location/latitude")
	require.Len(t, lat, 1)
	assert.InDelta(t, 1e-07, lat[0], 1e-12)
}

func TestV3_403WithBodyIsAClearError(t *testing.T) {
	mock := newMockV3()
	mock.forbidScope = true
	h := startV3(t, mock, nil)
	mock.addEvents(v3Event("A", h.at(time.Hour), h.at(time.Hour)))

	waitFor(t, func() bool { return h.logs.errorCount() >= 2 }, 5*time.Second, "errors reported")
	assert.Zero(t, h.sink.count())
	h.logs.mu.Lock()
	msg := h.logs.errors[0]
	h.logs.mu.Unlock()
	assert.Contains(t, msg, "audit-events.view")
	assert.Contains(t, msg, "View audit events")
	assert.Contains(t, msg, "account")
	tokenReqs, _, _, _ := mock.snapshot()
	assert.Equal(t, 1, tokenReqs, "a 403 with a body is not an expired token")

	// Once the permission is fixed, polling resumes from the checkpoint.
	mock.mu.Lock()
	mock.forbidScope = false
	mock.mu.Unlock()
	waitFor(t, func() bool { return h.sink.count() >= 1 }, 5*time.Second, "A shipped")
	assertExactlyOnce(t, h.shippedIDs(), "A")
	h.assertNoViolations()
}

func TestV3_RepeatedExpiredTokenIsReported(t *testing.T) {
	mock := newMockV3()
	// Every token the server issues is already expired.
	mock.issueExpired = true
	h := startV3(t, mock, nil)
	waitFor(t, func() bool { return h.logs.errorCount() >= 1 }, 5*time.Second, "error reported")
	h.logs.mu.Lock()
	msg := h.logs.errors[0]
	h.logs.mu.Unlock()
	assert.Contains(t, msg, "403")
	assert.Contains(t, msg, "audit-events.view")
}

func TestV3_BadClientCredentials(t *testing.T) {
	mock := newMockV3()
	mock.clientSecret = "the-real-secret"
	h := startV3(t, mock, nil)

	waitFor(t, func() bool { return h.logs.errorCount() >= 1 }, 5*time.Second, "error reported")
	h.logs.mu.Lock()
	msg := h.logs.errors[0]
	h.logs.mu.Unlock()
	assert.Contains(t, msg, "client_id and client_secret")
	assert.Contains(t, msg, "invalid_client")
	_, eventReqs, _, _ := mock.snapshot()
	assert.Zero(t, eventReqs, "no events request without a token")
	assert.Zero(t, h.sink.count())
	h.assertNoViolations()
}

func TestV3_TokenGrantNotAllowed(t *testing.T) {
	mock := newMockV3()
	mock.tokenGrantDisabled = true
	h := startV3(t, mock, nil)

	waitFor(t, func() bool { return h.logs.errorCount() >= 1 }, 5*time.Second, "error reported")
	h.logs.mu.Lock()
	msg := h.logs.errors[0]
	h.logs.mu.Unlock()
	assert.Contains(t, msg, "unauthorized_client")
	assert.Contains(t, msg, "Client credentials")
	assert.Zero(t, h.sink.count())
	h.assertNoViolations()
}

// --- rate limits and errors -----------------------------------------------------

func TestV3_429HonoursRetryAfter(t *testing.T) {
	mock := newMockV3()
	mock.maxPage = 1
	mock.retryAfter = "7"
	h := startV3(t, mock, nil)

	mock.addEvents(v3Event("A", h.at(time.Hour), h.at(time.Hour)))
	waitFor(t, func() bool { return h.sink.count() >= 1 }, 5*time.Second, "A shipped")

	// Rate limit the next two event requests and the next token request.
	mock.mu.Lock()
	mock.eventsRateLimited = 2
	mock.mu.Unlock()
	b, c := h.at(time.Hour+time.Second), h.at(time.Hour+2*time.Second)
	mock.addEvents(v3Event("B", b, b), v3Event("C", c, c))
	waitFor(t, func() bool { return h.sink.count() >= 3 }, 5*time.Second, "B and C shipped")

	mock.mu.Lock()
	for tok := range mock.tokens {
		mock.tokens[tok] = true
	}
	mock.tokenRateLimited = 1
	mock.mu.Unlock()
	d := h.at(time.Hour + 3*time.Second)
	mock.addEvents(v3Event("D", d, d))
	waitFor(t, func() bool { return h.sink.count() >= 4 }, 5*time.Second, "D shipped")
	h.waitQueries(2)

	var sevens int
	for _, w := range h.logs.recordedWaits() {
		if w == 7*time.Second {
			sevens++
		}
	}
	assert.Equal(t, 3, sevens, "each 429 waits Retry-After seconds")
	assertExactlyOnce(t, h.shippedIDs(), "A", "B", "C", "D")
	assert.Zero(t, h.logs.errorCount())
	h.assertNoViolations()
}

func TestV3_RetryAfterParsing(t *testing.T) {
	a := newAdapter(OnePasswordConfig{}, modeV3)
	now := time.Date(2026, 11, 15, 18, 0, 0, 0, time.UTC)
	a.v3.now = func() time.Time { return now }
	p := newV3Poller(a, t.Context())
	resp := func(v string) *http.Response {
		r := &http.Response{Header: http.Header{}}
		if v != "" {
			r.Header.Set("Retry-After", v)
		}
		return r
	}
	assert.Equal(t, 12*time.Second, p.retryAfter(resp("12")))
	assert.Equal(t, 90*time.Second, p.retryAfter(resp(now.Add(90*time.Second).Format(http.TimeFormat))))
	assert.Equal(t, defaultPollInterval, p.retryAfter(resp("")))
	assert.Equal(t, defaultPollInterval, p.retryAfter(resp("soon")))
	assert.Equal(t, time.Second, p.retryAfter(resp("0")))
	assert.Equal(t, time.Hour, p.retryAfter(resp("999999")))
}

func TestV3_ServerErrorsAreWarningsAndRetried(t *testing.T) {
	mock := newMockV3()
	mock.failEventRequest[1] = http.StatusServiceUnavailable
	mock.failEventRequest[2] = http.StatusGatewayTimeout
	h := startV3(t, mock, nil)
	mock.addEvents(v3Event("A", h.at(time.Hour), h.at(time.Hour)))

	waitFor(t, func() bool { return h.sink.count() >= 1 }, 5*time.Second, "A shipped")
	h.waitQueries(2)
	assertExactlyOnce(t, h.shippedIDs(), "A")
	assert.Zero(t, h.logs.errorCount())
	h.logs.mu.Lock()
	warnings := strings.Join(h.logs.warnings, "\n")
	h.logs.mu.Unlock()
	assert.Contains(t, warnings, "503")
	assert.Contains(t, warnings, "504")
	h.assertNoViolations()
}

func TestV3_UsesConfiguredAccount(t *testing.T) {
	mock := newMockV3()
	mock.account = "VZSYVT2LGHTBWBQGUJAIZVRABM"
	h := startV3(t, mock, func(a *OnePasswordAdapter) { a.conf.Account = "VZSYVT2LGHTBWBQGUJAIZVRABM" })
	mock.addEvents(v3Event("A", h.at(time.Hour), h.at(time.Hour)))
	waitFor(t, func() bool { return h.sink.count() >= 1 }, 5*time.Second, "A shipped")
	h.assertNoViolations()
}
