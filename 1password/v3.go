package usp_1password

// Events API v3 support.
//
// Reference: https://www.1password.dev/events-api/v3/conventions.md
//
// v3 uses OAuth 2.0 client credentials: the adapter exchanges client_id and
// client_secret (HTTP Basic) for a 15 minute bearer token at
// POST {base}/v1/oauth/token, then reads a single stream holding every event
// category from GET {base}/v3/accounts/{account}/audit-events.
//
// Polling follows the documented continuous-polling flow: each poll starts a
// query at start_time (exclusive, compared with insert_time), follows
// next_page_token until it is empty, and only then advances the checkpoint to
// the latest insert_time processed. Because start_time is exclusive, and
// because an event can become searchable slightly after a poll that already
// passed its insert_time, each query starts `lookback` before the checkpoint
// and events already shipped are skipped by `id`.

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

const (
	v3TokenPath   = "/v1/oauth/token"
	v3MaxPageSize = "1000"
	v3UserAgent   = "LimaCharlie-USP-Adapter/1.0"
	// defaultMaxUndated bounds the ids of events without a usable insert_time that
	// are remembered across queries. 1Password always sends insert_time, so
	// this only guards against a misbehaving server or proxy.
	defaultMaxUndated = 10000
	// maxPageBody bounds a page of events (1000 events) and maxSmallBody a
	// token response or an error body, so a misbehaving server or proxy
	// cannot make the adapter buffer an unbounded body.
	maxPageBody  = 64 << 20
	maxSmallBody = 64 << 10
)

// V3URL maps each region key to its Events API v3 base URL.
var V3URL = map[string]string{
	"business":   "https://api.1password.com",
	"enterprise": "https://api.ent.1password.com",
	"ca":         "https://api.1password.ca",
	"eu":         "https://api.1password.eu",
}

// v3Timings holds the v3 durations and limits. Tests shrink them so nothing
// waits real time.
type v3Timings struct {
	// lookback is how far before the checkpoint each query starts, so that
	// events sharing the checkpoint's insert_time (start_time is exclusive)
	// and events that became searchable late are not lost.
	lookback time.Duration
	// pageDelay paces requests within one query. The rate limit (600/min,
	// 30,000/h) is shared by every integration on the 1Password account.
	pageDelay time.Duration
	// tokenRefreshMargin renews the access token this long before it
	// expires.
	tokenRefreshMargin time.Duration
	// defaultRetryAfter is the wait after a 429 without a usable Retry-After.
	defaultRetryAfter time.Duration
	// maxRetryAfter caps a server-provided Retry-After.
	maxRetryAfter time.Duration
	// maxSeenIDs bounds the dedupe set while one query is being drained.
	maxSeenIDs int
	// maxUndated bounds the ids of events without a usable insert_time.
	maxUndated int
	// now and wait are the clock and the interruptible sleep (returns true
	// when ctx is done, i.e. the adapter is stopping).
	now  func() time.Time
	wait func(ctx context.Context, d time.Duration) bool
}

func defaultV3Timings() v3Timings {
	return v3Timings{
		lookback:           time.Minute,
		pageDelay:          250 * time.Millisecond,
		tokenRefreshMargin: time.Minute,
		defaultRetryAfter:  defaultPollInterval,
		maxRetryAfter:      time.Hour,
		maxSeenIDs:         200000,
		maxUndated:         defaultMaxUndated,
		now:                time.Now,
		wait:               sleepCtx,
	}
}

// sleepCtx sleeps for d, returning true early when ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return true
	case <-t.C:
		return ctx.Err() != nil
	}
}

// v3BaseURL resolves the configured endpoint into a v3 base URL. Region keys
// and the legacy events.* hosts map to their api.* host; any other https://
// URL with a host and no credentials, query or fragment is used as is.
func v3BaseURL(endpoint string) (string, error) {
	if v, ok := V3URL[endpoint]; ok {
		return v, nil
	}
	if !strings.HasPrefix(endpoint, "https://") {
		return "", fmt.Errorf("not a valid api endpoint: %s", endpoint)
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.Contains(endpoint, "#") || strings.Contains(endpoint, "?") {
		return "", errors.New("invalid endpoint: an https:// base URL needs a host and no credentials, query or fragment")
	}
	trimmed := strings.TrimRight(endpoint, "/")
	for key, legacy := range URL {
		if strings.EqualFold(trimmed, legacy) {
			return V3URL[key], nil
		}
	}
	return trimmed, nil
}

// v3Poller is the state of the single v3 polling goroutine.
type v3Poller struct {
	a   *OnePasswordAdapter
	ctx context.Context

	accessToken string
	tokenExpiry time.Time
	// issued keeps the last few access tokens so they are redacted from
	// error text even after being dropped.
	issued []string

	// floor is when the adapter started: nothing older is ever requested,
	// like the legacy mode which starts at "now".
	floor time.Time
	// checkpoint is the latest insert_time of a fully drained query.
	checkpoint time.Time
	// seen maps the id of each shipped event to its insert_time, for events
	// that a later query can return again (insert_time >= checkpoint -
	// lookback).
	seen map[string]time.Time
	// undated holds the ids of shipped events without a usable insert_time.
	undated idFIFO
}

func newV3Poller(a *OnePasswordAdapter, ctx context.Context) *v3Poller {
	now := a.v3.now()
	return &v3Poller{
		a:          a,
		ctx:        ctx,
		floor:      now,
		checkpoint: now,
		seen:       map[string]time.Time{},
	}
}

func (a *OnePasswordAdapter) pollV3() {
	defer a.wgSenders.Done()
	defer a.conf.ClientOptions.DebugLog("fetching of v3 audit events exiting")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		a.doStop.Wait()
		cancel()
	}()

	p := newV3Poller(a, ctx)
	a.v3state = p
	a.conf.ClientOptions.DebugLog(fmt.Sprintf("requesting v3 audit events from %s starting now", a.endpoint))
	for !a.doStop.WaitFor(a.pollInterval) {
		if !p.pollOnce() {
			return
		}
	}
}

// v3Page is one page of the audit events response.
type v3Page struct {
	Results       []json.RawMessage `json:"results"`
	NextPageToken string            `json:"next_page_token"`
}

// pollOnce runs one query from the checkpoint and drains every page. It
// returns false when the adapter must stop. On any failure the checkpoint is
// kept, so the next tick restarts the query from it; already-shipped events
// are skipped by id.
func (p *v3Poller) pollOnce() bool {
	a := p.a
	start := p.checkpoint.Add(-a.v3.lookback)
	if start.Before(p.floor) {
		start = p.floor
	}
	params := url.Values{
		"start_time":    {start.UTC().Format(time.RFC3339Nano)},
		"max_page_size": {v3MaxPageSize},
	}

	latest := p.checkpoint
	pageTokens := map[string]struct{}{}
	evicted := 0
	defer func() {
		if evicted > 0 {
			p.warn(fmt.Sprintf("1password v3: more than %d events without insert_time; forgot the %d oldest, which may be shipped again", a.v3.maxUndated, evicted))
		}
	}()
	for {
		page, ok := p.fetchPage(params)
		if !ok {
			return !a.doStop.IsSet()
		}

		for _, raw := range page.Results {
			ev, err := decodeEvent(raw)
			if err != nil {
				// The decoder error can quote event data: log a fixed text.
				p.warn("1password v3: skipping an event that is not valid JSON")
				continue
			}
			id := dedupeKey(ev, raw)
			inserted, known := time.Time{}, false
			if s, ok := ev.GetString("insert_time"); ok {
				if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
					inserted, known = t, true
					if t.After(latest) {
						latest = t
					}
				}
			}
			// Check both sets: a replay may carry a usable insert_time where
			// an earlier response did not, or the reverse.
			_, dup := p.seen[id]
			if dup && !known && !p.undated.has(id) {
				// Shipped earlier with an insert_time, now served without
				// one: its seen entry may be pruned while this replay keeps
				// coming back, so remember it as undated too.
				if p.undated.add(id, a.v3.maxUndated) {
					evicted++
				}
			}
			if dup || p.undated.has(id) {
				continue
			}
			if !known {
				// No usable insert_time: nothing tells when a query stops
				// returning it, so its id goes in a separate set that time
				// based pruning never touches.
				if !p.ship(ev) {
					return false
				}
				if p.undated.add(id, a.v3.maxUndated) {
					evicted++
				}
				continue
			}
			if !p.ship(ev) {
				return false
			}
			p.seen[id] = inserted
		}
		if len(p.seen) > a.v3.maxSeenIDs {
			// Very large query: keep memory bounded by forgetting ids far
			// below the newest event of this query. Only a restart of this
			// same query after a failure could return them again.
			p.prune(latest.Add(-a.v3.lookback))
		}

		if page.NextPageToken == "" {
			break
		}
		if _, cycle := pageTokens[page.NextPageToken]; cycle {
			p.warn("1password v3: next_page_token repeated within one query, retrying the query next tick")
			return true
		}
		pageTokens[page.NextPageToken] = struct{}{}
		// The page token carries the original query settings; time bounds
		// must not be sent with it.
		params = url.Values{"page_token": {page.NextPageToken}}
		if a.v3.wait(p.ctx, a.v3.pageDelay) {
			return false
		}
	}

	p.checkpoint = latest
	p.prune(p.checkpoint.Add(-a.v3.lookback))
	return true
}

// idFIFO is a bounded set of ids that forgets the oldest when full.
type idFIFO struct {
	ids   map[string]struct{}
	order []string
}

func (f *idFIFO) has(id string) bool {
	_, ok := f.ids[id]
	return ok
}

// add records id and reports whether an older id had to be forgotten.
func (f *idFIFO) add(id string, max int) bool {
	if f.ids == nil {
		f.ids = map[string]struct{}{}
	}
	f.ids[id] = struct{}{}
	f.order = append(f.order, id)
	if len(f.order) <= max {
		return false
	}
	delete(f.ids, f.order[0])
	f.order = f.order[1:]
	return true
}

// decodeEvent decodes one event, keeping integers exact. Numbers that the
// exact decoder rejects (exponent notation such as 1e-07, integers beyond 64
// bits) fall back to float64 rather than dropping the event.
func decodeEvent(raw []byte) (utils.Dict, error) {
	if item, err := utils.UnmarshalCleanJSON(string(raw)); err == nil {
		return utils.Dict(item), nil
	}
	item := map[string]interface{}{}
	if err := json.Unmarshal(raw, &item); err != nil {
		return nil, err
	}
	return utils.Dict(item), nil
}

// dedupeKey is the event's id. Every v3 event carries one; should one come
// without it, a hash of the raw event stands in so that it is not shipped
// again by the overlapping queries.
func dedupeKey(ev utils.Dict, raw []byte) string {
	if id, ok := ev.GetString("id"); ok && id != "" {
		return "id:" + id
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

var errBodyTooLarge = errors.New("response body too large")

// readBody reads at most limit bytes of a response body.
func readBody(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("%w (over %d bytes)", errBodyTooLarge, limit)
	}
	return b, nil
}

// prune forgets ids inserted before the cutoff: no query can return them
// again.
func (p *v3Poller) prune(cutoff time.Time) {
	for id, t := range p.seen {
		if t.Before(cutoff) {
			delete(p.seen, id)
		}
	}
}

// ship sends one event unmodified. It returns false when the adapter must
// stop.
func (p *v3Poller) ship(ev utils.Dict) bool {
	a := p.a
	tsMs := uint64(time.Now().UnixNano() / int64(time.Millisecond))
	if s, ok := ev.GetString("create_time"); ok {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			tsMs = uint64(t.UnixNano() / int64(time.Millisecond))
		}
	}
	msg := &protocol.DataMessage{
		JsonPayload: ev,
		TimestampMs: tsMs,
	}
	err := a.uspClient.Ship(msg, 10*time.Second)
	if err == uspclient.ErrorBufferFull {
		p.warn("stream falling behind")
		err = a.uspClient.Ship(msg, 1*time.Hour)
	}
	if err == nil {
		return true
	}
	if err != uspclient.ErrorClosed {
		p.fail(fmt.Errorf("Ship(): %v", err))
	}
	a.doStop.Set()
	return false
}

// fetchPage issues one audit events request, getting or renewing the access
// token as needed. It waits out 429s and retries once with a new token after
// a 401 or an empty-body 403 (an expired token). It returns false on any
// other failure, after reporting it.
func (p *v3Poller) fetchPage(params url.Values) (*v3Page, bool) {
	a := p.a
	eventsURL := fmt.Sprintf("%s/v3/accounts/%s/audit-events?%s", a.endpoint, url.PathEscape(a.conf.account()), params.Encode())
	renewed := false
	for {
		token, ok := p.token()
		if !ok {
			return nil, false
		}
		req, err := http.NewRequestWithContext(p.ctx, http.MethodGet, eventsURL, nil)
		if err != nil {
			p.fail(fmt.Errorf("1password v3: building request: %v", err))
			return nil, false
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", v3UserAgent)

		resp, err := a.httpClient.Do(req)
		if err != nil {
			if p.ctx.Err() == nil {
				p.warn("1password v3 audit events request failed: " + transportError(err))
			}
			return nil, false
		}
		limit := int64(maxSmallBody)
		if resp.StatusCode == http.StatusOK {
			limit = maxPageBody
		}
		body, readErr := readBody(resp.Body, limit)
		resp.Body.Close()

		switch {
		case resp.StatusCode == http.StatusOK:
			if readErr != nil {
				p.warn("1password v3 audit events: reading response: " + transportError(readErr))
				return nil, false
			}
			page := &v3Page{}
			if err := json.Unmarshal(body, page); err != nil {
				p.fail(fmt.Errorf("1password v3 audit events: response is not valid JSON (%d bytes)", len(body)))
				return nil, false
			}
			return page, true

		case resp.StatusCode == http.StatusTooManyRequests:
			d := p.retryAfter(resp)
			p.warn(fmt.Sprintf("1password v3 audit events rate limited (429), waiting %s", d))
			if a.v3.wait(p.ctx, d) {
				return nil, false
			}
			continue

		case resp.StatusCode == http.StatusUnauthorized,
			resp.StatusCode == http.StatusForbidden && readErr == nil && len(strings.TrimSpace(string(body))) == 0:
			// An expired or revoked token: get a new one and retry once.
			p.dropToken()
			if !renewed {
				renewed = true
				continue
			}
			if resp.StatusCode == http.StatusUnauthorized {
				p.fail(fmt.Errorf("1password v3 audit events: access token rejected (401 %s); check that endpoint matches the 1Password account's region", describeAPIError(body)))
			} else {
				p.fail(errors.New("1password v3 audit events: access denied (403) even with a new access token; check that the OAuth application has the \"View audit events\" (audit-events.view) scope and that account is \"-\" or the ID of the account that owns the application"))
			}
			return nil, false

		case resp.StatusCode == http.StatusForbidden:
			p.fail(fmt.Errorf("1password v3 audit events: permission denied (403 %s); the OAuth application needs the \"View audit events\" (audit-events.view) scope, and account (%q) must be \"-\" or the ID of the account that owns the application", describeAPIError(body), a.conf.account()))
			return nil, false

		default:
			p.warn(fmt.Sprintf("1password v3 audit events non-200: %s %s", statusText(resp.StatusCode), describeAPIError(body)))
			return nil, false
		}
	}
}

func (p *v3Poller) dropToken() {
	p.accessToken = ""
	p.tokenExpiry = time.Time{}
}

// token returns a valid access token, requesting a new one when there is
// none or the current one is about to expire.
func (p *v3Poller) token() (string, bool) {
	a := p.a
	if p.accessToken != "" && a.v3.now().Before(p.tokenExpiry.Add(-a.v3.tokenRefreshMargin)) {
		return p.accessToken, true
	}
	p.dropToken()

	form := url.Values{"grant_type": {"client_credentials"}}.Encode()
	for {
		req, err := http.NewRequestWithContext(p.ctx, http.MethodPost, a.endpoint+v3TokenPath, strings.NewReader(form))
		if err != nil {
			p.fail(fmt.Errorf("1password v3: building token request: %v", err))
			return "", false
		}
		req.SetBasicAuth(a.conf.ClientID, a.conf.ClientSecret)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", v3UserAgent)

		requestedAt := a.v3.now()
		resp, err := a.httpClient.Do(req)
		if err != nil {
			if p.ctx.Err() == nil {
				p.warn("1password v3 token request failed: " + transportError(err))
			}
			return "", false
		}
		body, readErr := readBody(resp.Body, maxSmallBody)
		resp.Body.Close()

		switch resp.StatusCode {
		case http.StatusOK:
			if readErr != nil {
				p.warn("1password v3 token response: " + transportError(readErr))
				return "", false
			}
			var tr struct {
				AccessToken string `json:"access_token"`
				ExpiresIn   int64  `json:"expires_in"`
			}
			if err := json.Unmarshal(body, &tr); err != nil || tr.AccessToken == "" {
				p.fail(errors.New("1password v3 token response has no access_token"))
				return "", false
			}
			lifetime := time.Duration(tr.ExpiresIn) * time.Second
			if lifetime <= 0 {
				lifetime = 900 * time.Second
			}
			p.accessToken = tr.AccessToken
			p.tokenExpiry = requestedAt.Add(lifetime)
			p.issued = append(p.issued, tr.AccessToken)
			if len(p.issued) > 4 {
				p.issued = p.issued[len(p.issued)-4:]
			}
			return p.accessToken, true

		case http.StatusTooManyRequests:
			d := p.retryAfter(resp)
			p.warn(fmt.Sprintf("1password v3 token request rate limited (429), waiting %s", d))
			if a.v3.wait(p.ctx, d) {
				return "", false
			}
			continue

		case http.StatusUnauthorized:
			p.fail(fmt.Errorf("1password v3 token request rejected (401 %s); check client_id and client_secret, and that endpoint matches the 1Password account's region", describeOAuthError(body)))
			return "", false

		case http.StatusBadRequest:
			p.fail(fmt.Errorf("1password v3 token request failed (400 %s); the OAuth application must use the Client credentials grant type", describeOAuthError(body)))
			return "", false

		default:
			p.warn(fmt.Sprintf("1password v3 token request non-200: %s %s", statusText(resp.StatusCode), describeOAuthError(body)))
			return "", false
		}
	}
}

// retryAfter reads Retry-After (seconds or an HTTP date).
func (p *v3Poller) retryAfter(resp *http.Response) time.Duration {
	t := p.a.v3
	d := t.defaultRetryAfter
	if v := strings.TrimSpace(resp.Header.Get("Retry-After")); v != "" {
		if secs, err := strconv.ParseInt(v, 10, 64); err == nil && secs >= 0 {
			// Compare in seconds first so a huge value cannot overflow.
			if secs > int64(t.maxRetryAfter/time.Second) {
				d = t.maxRetryAfter
			} else {
				d = time.Duration(secs) * time.Second
			}
		} else if at, err := http.ParseTime(v); err == nil {
			d = at.Sub(t.now())
		}
	}
	if d <= 0 {
		d = time.Second
	}
	if d > t.maxRetryAfter {
		d = t.maxRetryAfter
	}
	return d
}

// warn and fail report through the client options with any credential or
// access token removed, since upstream error text (from a custom endpoint or a
// proxy) could echo request headers back.
func (p *v3Poller) warn(msg string) {
	p.a.conf.ClientOptions.OnWarning(p.redact(msg))
}

func (p *v3Poller) fail(err error) {
	p.a.conf.ClientOptions.OnError(errors.New(p.redact(err.Error())))
}

func (p *v3Poller) redact(s string) string {
	conf := p.a.conf
	secrets := []string{p.accessToken, conf.ClientSecret}
	if conf.ClientID != "" || conf.ClientSecret != "" {
		secrets = append(secrets, base64.StdEncoding.EncodeToString([]byte(conf.ClientID+":"+conf.ClientSecret)))
	}
	secrets = append(secrets, p.issued...)
	// Longest first, so a secret that is a prefix of another cannot leave
	// the other's suffix behind.
	sort.Slice(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
	for _, sec := range secrets {
		if sec != "" {
			s = strings.ReplaceAll(s, sec, "[REDACTED]")
		}
	}
	return s
}

// knownErrorCodes are the documented machine-readable error identifiers of
// the Events API ({code}) and the OAuth endpoints ({error}). Only these are
// logged; anything else could be server-chosen text.
var knownErrorCodes = map[string]struct{}{
	// Events API
	"invalid_argument": {}, "unauthenticated": {}, "permission_denied": {},
	"not_found": {}, "method_not_allowed": {}, "resource_exhausted": {},
	"internal": {}, "unavailable": {}, "deadline_exceeded": {}, "canceled": {},
	// OAuth
	"invalid_request": {}, "invalid_client": {}, "invalid_grant": {},
	"unauthorized_client": {}, "unsupported_grant_type": {}, "invalid_scope": {},
	"unauthorized": {}, "server_error": {}, "temporarily_unavailable": {},
}

// describeAPIError renders an Events API error body ({code, message}) for a
// log line, and describeOAuthError an OAuth one ({error, ...}). Only the
// machine-readable code is logged, and only when it is a plain identifier:
// upstream free text (from 1Password, a proxy or a custom endpoint) could
// echo request credentials in any encoding, so it never reaches the logs.
// The log lines carry our own hint for every status instead.
func describeAPIError(body []byte) string {
	return describeErrorCode(body, "code")
}

func describeOAuthError(body []byte) string {
	return describeErrorCode(body, "error")
}

func describeErrorCode(body []byte, field string) string {
	if len(body) == 0 {
		return "(empty body)"
	}
	var e map[string]interface{}
	if json.Unmarshal(body, &e) == nil {
		if code, ok := e[field].(string); ok {
			if _, known := knownErrorCodes[code]; known {
				return code
			}
		}
	}
	return fmt.Sprintf("(%d byte body not logged)", len(body))
}

// transportError renders a request or body-read error as a local category.
// The raw error text can quote server-controlled data (Go quotes a malformed
// redirect Location header, for one), so it is never logged.
func transportError(err error) string {
	var ne net.Error
	switch {
	case err == nil:
		return "unknown error"
	case errors.Is(err, errBodyTooLarge):
		return err.Error()
	case errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()):
		return "timeout"
	}
	var dnsErr *net.DNSError
	var opErr *net.OpError
	var certErr *tls.CertificateVerificationError
	var recordErr tls.RecordHeaderError
	switch {
	case errors.As(err, &dnsErr):
		return "DNS lookup failed"
	case errors.As(err, &certErr):
		return "TLS certificate verification failed"
	case errors.As(err, &recordErr):
		return "TLS handshake failed (endpoint does not speak TLS)"
	case errors.As(err, &opErr):
		return fmt.Sprintf("network error (%s)", opErr.Op)
	case errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF):
		return "connection closed by the server"
	}
	return "request error (details not logged)"
}

// statusText is the status line to log: the code and Go's own text for it,
// never the server-provided reason phrase.
func statusText(code int) string {
	return fmt.Sprintf("%d %s", code, http.StatusText(code))
}
