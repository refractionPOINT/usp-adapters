// Package usp_cortex_xdr implements a USP adapter for the Palo Alto Networks
// Cortex XDR public API (https://api-<tenant>.xdr.<region>.paloaltonetworks.com).
//
// The adapter polls a small set of Cortex XDR endpoints, each modeled as a
// "feed": alerts, incidents, management audit logs and agent audit reports.
// Every Cortex list endpoint shares the same request shape -- a POST with a
// request_data body holding filters, a search_from/search_to offset window and
// a sort -- so each feed is just an endpoint path plus the names of its time
// filter, result key, id and timestamp fields.
//
// Events are forwarded to LimaCharlie in their original Cortex XDR JSON form;
// the adapter does not reshape payloads. The feed name becomes the event type.
package usp_cortex_xdr

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

const (
	// pageSize is the largest result window the Cortex XDR list endpoints
	// accept (search_to - search_from <= 100).
	pageSize = 100

	defaultPollInterval     = 1 * time.Minute
	defaultInitialLookback  = 24 * time.Hour
	defaultOverlap          = 5 * time.Minute
	defaultMaxPages         = 50
	defaultDedupeTTL        = 7 * 24 * time.Hour
	dedupeBucketWindow      = 1 * time.Hour
	defaultMaxRetryAttempts = 3
	defaultRetryBaseDelay   = 5 * time.Second
	defaultMaxRetryDelay    = 60 * time.Second

	shipTimeout = 10 * time.Second

	KeyTypeAdvanced = "advanced"
	KeyTypeStandard = "standard"

	// Feed names. Each becomes the EventType of the events it ships.
	FeedAlerts          = "alert"
	FeedIncidents       = "incident"
	FeedManagementAudit = "management_audit"
	FeedAgentAudit      = "agent_audit"
)

// feed describes one Cortex XDR list endpoint.
type feed struct {
	// Name labels the feed and becomes the EventType of every shipped event.
	Name string
	// Path is the API path relative to the tenant root.
	Path string
	// FilterField is the request filter field used for the incremental
	// "newer than checkpoint" query; results are sorted ascending on it.
	FilterField string
	// ReplyKey is the key under "reply" holding the result array.
	ReplyKey string
	// IDFields are joined to form the dedupe key. When none are present the
	// record's content hash is used.
	IDFields []string
	// TimeFields are probed in order for the record's event time (epoch ms),
	// which is also what the feed's checkpoint advances on.
	TimeFields []string
}

// Endpoint definitions follow the Cortex XDR public API reference.
var (
	alertsFeed = feed{
		Name:        FeedAlerts,
		Path:        "/public_api/v2/alerts/get_alerts_multi_events",
		FilterField: "creation_time",
		ReplyKey:    "alerts",
		IDFields:    []string{"alert_id"},
		// detection_timestamp is never later than local_insert_ts, so using
		// it for the checkpoint can only widen the next query (re-seen
		// records are deduped), never skip records.
		TimeFields: []string{"detection_timestamp", "local_insert_ts"},
	}
	incidentsFeed = feed{
		Name:        FeedIncidents,
		Path:        "/public_api/v1/incidents/get_incidents",
		FilterField: "modification_time",
		ReplyKey:    "incidents",
		// Including modification_time makes every change to an incident
		// (status, severity, assignment, alerts linked) ship as a new event.
		IDFields:   []string{"incident_id", "modification_time"},
		TimeFields: []string{"modification_time", "creation_time"},
	}
	managementAuditFeed = feed{
		Name:        FeedManagementAudit,
		Path:        "/public_api/v1/audits/management_logs",
		FilterField: "timestamp",
		ReplyKey:    "data",
		IDFields:    []string{"AUDIT_ID"},
		TimeFields:  []string{"AUDIT_INSERT_TIME"},
	}
	agentAuditFeed = feed{
		Name:        FeedAgentAudit,
		Path:        "/public_api/v1/audits/agents_reports",
		FilterField: "timestamp",
		ReplyKey:    "data",
		// Agent reports carry no unique id; fall back to the content hash.
		IDFields:   nil,
		TimeFields: []string{"TIMESTAMP", "RECEIVEDTIME"},
	}
)

type CortexXDRConfig struct {
	ClientOptions uspclient.ClientOptions `json:"client_options" yaml:"client_options"`

	// FQDN is the tenant API hostname shown by "Copy API URL" on the Cortex
	// XDR API Keys page, e.g. "api-<tenant>.xdr.us.paloaltonetworks.com".
	// A leading "https://" and trailing "/" are tolerated.
	FQDN string `json:"fqdn" yaml:"fqdn"`
	// BaseURL overrides the full API root (scheme included). Takes precedence
	// over FQDN when set.
	BaseURL string `json:"base_url" yaml:"base_url"`

	// APIKeyID is the numeric key ID from the API Keys table.
	APIKeyID string `json:"api_key_id" yaml:"api_key_id"`
	// APIKey is the secret key value.
	APIKey string `json:"api_key" yaml:"api_key"`
	// KeyType is "advanced" (default) or "standard", matching the security
	// level chosen when the key was generated.
	KeyType string `json:"key_type" yaml:"key_type"`

	// Feed selection. A nil (absent) value takes the default: alerts,
	// incidents and management audit on; agent audit off. At least one feed
	// must be enabled.
	CollectAlerts          *bool `json:"collect_alerts" yaml:"collect_alerts"`
	CollectIncidents       *bool `json:"collect_incidents" yaml:"collect_incidents"`
	CollectManagementAudit *bool `json:"collect_management_audit" yaml:"collect_management_audit"`
	CollectAgentAudit      *bool `json:"collect_agent_audit" yaml:"collect_agent_audit"`

	// PollInterval is the wait between polls of each feed. Default 1 minute.
	PollInterval time.Duration `json:"poll_interval" yaml:"poll_interval"`
	// InitialLookback is how far back the first poll after startup reaches.
	// Default 24 hours.
	InitialLookback time.Duration `json:"initial_lookback" yaml:"initial_lookback"`
	// Overlap is how far before the checkpoint each poll re-queries, to catch
	// records indexed late. Default 5 minutes; re-seen records are deduped.
	Overlap time.Duration `json:"overlap" yaml:"overlap"`
	// MaxPages caps the pages (of 100 records) fetched per feed per poll. A
	// large backlog is drained over successive polls. Default 50.
	MaxPages int `json:"max_pages" yaml:"max_pages"`
	// DedupeTTL is how long a record's key is remembered. Default 7 days.
	DedupeTTL time.Duration `json:"dedupe_ttl" yaml:"dedupe_ttl"`

	// Retry tuning for transient API failures (429, 5xx, network errors).
	MaxRetryAttempts int           `json:"max_retry_attempts" yaml:"max_retry_attempts"`
	RetryBaseDelay   time.Duration `json:"retry_base_delay" yaml:"retry_base_delay"`
	MaxRetryDelay    time.Duration `json:"max_retry_delay" yaml:"max_retry_delay"`

	// Deduper, when set, replaces the built-in in-memory deduper. Not
	// settable through a config file; a seam for tests and embedders.
	Deduper utils.Deduper `json:"-" yaml:"-"`
}

func boolOr(p *bool, def bool) bool {
	if p == nil {
		return def
	}
	return *p
}

// feeds returns the enabled feeds for this configuration.
func (c *CortexXDRConfig) feeds() []feed {
	var out []feed
	if boolOr(c.CollectAlerts, true) {
		out = append(out, alertsFeed)
	}
	if boolOr(c.CollectIncidents, true) {
		out = append(out, incidentsFeed)
	}
	if boolOr(c.CollectManagementAudit, true) {
		out = append(out, managementAuditFeed)
	}
	if boolOr(c.CollectAgentAudit, false) {
		out = append(out, agentAuditFeed)
	}
	return out
}

func (c *CortexXDRConfig) Validate() error {
	if err := c.ClientOptions.Validate(); err != nil {
		return fmt.Errorf("client_options: %v", err)
	}
	if c.FQDN == "" && c.BaseURL == "" {
		return errors.New("missing fqdn")
	}
	if c.APIKeyID == "" {
		return errors.New("missing api_key_id")
	}
	if c.APIKey == "" {
		return errors.New("missing api_key")
	}
	c.KeyType = strings.ToLower(strings.TrimSpace(c.KeyType))
	if c.KeyType == "" {
		c.KeyType = KeyTypeAdvanced
	}
	if c.KeyType != KeyTypeAdvanced && c.KeyType != KeyTypeStandard {
		return fmt.Errorf("invalid key_type: %q (must be %q or %q)", c.KeyType, KeyTypeAdvanced, KeyTypeStandard)
	}
	if len(c.feeds()) == 0 {
		return errors.New("no feeds enabled: enable at least one of collect_alerts, collect_incidents, collect_management_audit, collect_agent_audit")
	}
	if c.PollInterval <= 0 {
		c.PollInterval = defaultPollInterval
	}
	if c.InitialLookback <= 0 {
		c.InitialLookback = defaultInitialLookback
	}
	if c.Overlap <= 0 {
		c.Overlap = defaultOverlap
	}
	if c.MaxPages <= 0 {
		c.MaxPages = defaultMaxPages
	}
	if c.DedupeTTL <= 0 {
		c.DedupeTTL = defaultDedupeTTL
	}
	if c.MaxRetryAttempts <= 0 {
		c.MaxRetryAttempts = defaultMaxRetryAttempts
	}
	if c.RetryBaseDelay <= 0 {
		c.RetryBaseDelay = defaultRetryBaseDelay
	}
	if c.MaxRetryDelay <= 0 {
		c.MaxRetryDelay = defaultMaxRetryDelay
	}
	return nil
}

// resolveBaseURL computes the API root from the config.
func resolveBaseURL(c CortexXDRConfig) string {
	if c.BaseURL != "" {
		return strings.TrimRight(c.BaseURL, "/")
	}
	host := strings.TrimSpace(c.FQDN)
	host = strings.TrimPrefix(host, "https://")
	host = strings.TrimPrefix(host, "http://")
	host = strings.TrimRight(host, "/")
	return "https://" + host
}

// uspSink is the subset of *uspclient.Client the adapter depends on, so tests
// can substitute an in-memory sink. *uspclient.Client satisfies it unchanged.
type uspSink interface {
	Ship(message *protocol.DataMessage, timeout time.Duration) error
	Drain(timeout time.Duration) error
	Close() ([]*protocol.DataMessage, error)
}

type CortexXDRAdapter struct {
	conf       CortexXDRConfig
	uspClient  uspSink
	httpClient *http.Client
	baseURL    string

	deduper     utils.Deduper
	ownsDeduper bool

	chStopped chan struct{}
	wgSenders sync.WaitGroup
	doStop    *utils.Event

	closeOnce sync.Once
	closeErr  error
}

// NewCortexXDRAdapter creates a Cortex XDR adapter wired to LimaCharlie.
func NewCortexXDRAdapter(ctx context.Context, conf CortexXDRConfig) (*CortexXDRAdapter, chan struct{}, error) {
	return newCortexXDRAdapter(ctx, conf, nil)
}

// newCortexXDRAdapter is the implementation behind NewCortexXDRAdapter. When
// sink is non-nil it is used in place of a real LimaCharlie client.
func newCortexXDRAdapter(ctx context.Context, conf CortexXDRConfig, sink uspSink) (*CortexXDRAdapter, chan struct{}, error) {
	if err := conf.Validate(); err != nil {
		return nil, nil, err
	}

	a := &CortexXDRAdapter{
		conf:      conf,
		baseURL:   resolveBaseURL(conf),
		doStop:    utils.NewEvent(),
		chStopped: make(chan struct{}),
		httpClient: &http.Client{
			Timeout: 60 * time.Second,
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				DialContext:         (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
				TLSHandshakeTimeout: 10 * time.Second,
			},
		},
	}

	a.deduper = conf.Deduper
	if a.deduper == nil {
		window := dedupeBucketWindow
		if window > conf.DedupeTTL {
			window = conf.DedupeTTL
		}
		d, err := utils.NewLocalDeduper(window, conf.DedupeTTL)
		if err != nil {
			return nil, nil, fmt.Errorf("cortex_xdr: deduper: %v", err)
		}
		a.deduper = d
		a.ownsDeduper = true
	}

	if sink != nil {
		a.uspClient = sink
	} else {
		c, err := uspclient.NewClient(ctx, conf.ClientOptions)
		if err != nil {
			if a.ownsDeduper {
				a.deduper.Close()
			}
			return nil, nil, err
		}
		a.uspClient = c
	}

	startMs := time.Now().Add(-conf.InitialLookback).UnixMilli()
	for _, f := range conf.feeds() {
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("cortex_xdr: starting feed %q -> %s", f.Name, f.Path))
		a.wgSenders.Add(1)
		go a.runFeed(f, startMs)
	}

	go func() {
		a.wgSenders.Wait()
		close(a.chStopped)
	}()

	return a, a.chStopped, nil
}

// Close stops the adapter. It is idempotent.
func (a *CortexXDRAdapter) Close() error {
	defer utils.StopBlockedProducers(a.uspClient)()
	a.closeOnce.Do(func() {
		a.conf.ClientOptions.DebugLog("cortex_xdr: closing")
		a.doStop.Set()
		a.wgSenders.Wait()
		err1 := a.uspClient.Drain(1 * time.Minute)
		_, err2 := utils.CloseUSP(a.uspClient, a.conf.ClientOptions)
		a.httpClient.CloseIdleConnections()
		if a.ownsDeduper {
			a.deduper.Close()
		}
		if err1 != nil {
			a.closeErr = err1
		} else {
			a.closeErr = err2
		}
	})
	return a.closeErr
}

// runFeed polls one feed until the adapter stops. The checkpoint (epoch ms of
// the newest record seen) is held in memory; after a restart the feed resumes
// from InitialLookback.
func (a *CortexXDRAdapter) runFeed(f feed, checkpointMs int64) {
	defer a.wgSenders.Done()
	defer a.conf.ClientOptions.DebugLog(fmt.Sprintf("cortex_xdr: feed %q stopped", f.Name))

	overlap := a.conf.Overlap
	wait := false
	for {
		if wait && a.doStop.WaitFor(a.conf.PollInterval) {
			return
		}
		next, truncated, ok := a.pollFeed(f, checkpointMs, overlap)
		if a.doStop.IsSet() {
			return
		}
		if truncated && ok && next <= checkpointMs {
			// More than max_pages*100 records share one timestamp; step
			// past it rather than re-reading the same pages forever.
			a.conf.ClientOptions.OnWarning(fmt.Sprintf(
				"cortex_xdr: feed %q: more than %d records at timestamp %d; some may be skipped -- raise max_pages",
				f.Name, a.conf.MaxPages*pageSize, checkpointMs))
			next = checkpointMs + 1
		}
		checkpointMs = next

		// A poll cut short by max_pages resumes immediately, from exactly
		// the checkpoint: re-applying the overlap would re-read the same
		// pages and never make progress through a large backlog.
		if truncated && ok {
			overlap = 0
			wait = false
		} else {
			overlap = a.conf.Overlap
			wait = true
		}
	}
}

// pollFeed fetches every record newer than (checkpoint - overlap), oldest
// first, up to MaxPages pages. It returns the advanced checkpoint, whether the
// poll stopped at MaxPages with more records pending, and whether it completed
// without error. Records already shipped are skipped by the deduper.
//
// Errors from the Cortex API are reported with OnWarning and only abandon the
// current poll: the host treats OnError as fatal and would restart the
// adapter, which cannot fix a problem on the Cortex side. Only a failure to
// ship to LimaCharlie is fatal.
func (a *CortexXDRAdapter) pollFeed(f feed, checkpointMs int64, overlap time.Duration) (int64, bool, bool) {
	sinceMs := checkpointMs - overlap.Milliseconds()
	if sinceMs < 0 {
		sinceMs = 0
	}
	newest := checkpointMs
	nSeen, nShipped := 0, 0
	truncated := false

	for page := 0; !a.doStop.IsSet(); page++ {
		if page >= a.conf.MaxPages {
			a.conf.ClientOptions.DebugLog(fmt.Sprintf(
				"cortex_xdr: feed %q reached max_pages=%d; resuming from checkpoint", f.Name, a.conf.MaxPages))
			truncated = true
			break
		}

		items, err := a.fetchPage(f, sinceMs, page*pageSize)
		if err != nil {
			if !a.doStop.IsSet() {
				a.conf.ClientOptions.OnWarning(fmt.Sprintf("cortex_xdr: feed %q: %v", f.Name, err))
			}
			return newest, false, false
		}

		for _, item := range items {
			nSeen++
			ts := recordTimeMs(f, item)
			if ts > newest {
				newest = ts
			}
			if a.deduper.CheckAndAdd(f.Name + "|" + recordID(f, item)) {
				continue
			}
			if !a.ship(f, item, ts) {
				return newest, false, false
			}
			nShipped++
		}

		if len(items) < pageSize {
			break
		}
	}

	a.conf.ClientOptions.DebugLog(fmt.Sprintf(
		"cortex_xdr: feed %q poll complete (seen=%d shipped=%d)", f.Name, nSeen, nShipped))
	return newest, truncated, true
}

// fetchPage requests one page, retrying transient failures with backoff.
func (a *CortexXDRAdapter) fetchPage(f feed, sinceMs int64, offset int) ([]utils.Dict, error) {
	body := map[string]interface{}{
		"request_data": map[string]interface{}{
			"filters": []map[string]interface{}{
				{"field": f.FilterField, "operator": "gte", "value": sinceMs},
			},
			"search_from": offset,
			"search_to":   offset + pageSize,
			"sort":        map[string]interface{}{"field": f.FilterField, "keyword": "asc"},
		},
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}

	delay := a.conf.RetryBaseDelay
	var lastErr error
	for attempt := 1; attempt <= a.conf.MaxRetryAttempts; attempt++ {
		if a.doStop.IsSet() {
			return nil, errors.New("stopping")
		}
		raw, retryable, err := a.post(f.Path, payload)
		if err == nil {
			return extractItems(raw, f.ReplyKey)
		}
		lastErr = err
		if !retryable || attempt == a.conf.MaxRetryAttempts {
			break
		}
		a.conf.ClientOptions.DebugLog(fmt.Sprintf(
			"cortex_xdr: feed %q attempt %d/%d failed: %v; retrying in %s",
			f.Name, attempt, a.conf.MaxRetryAttempts, err, delay))
		if a.doStop.WaitFor(delay) {
			return nil, errors.New("stopping")
		}
		delay *= 2
		if delay > a.conf.MaxRetryDelay {
			delay = a.conf.MaxRetryDelay
		}
	}
	return nil, lastErr
}

// post sends one authenticated request. The bool reports whether the failure
// is worth retrying.
func (a *CortexXDRAdapter) post(path string, payload []byte) ([]byte, bool, error) {
	req, err := http.NewRequest(http.MethodPost, a.baseURL+path, bytes.NewReader(payload))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	for k, v := range authHeaders(a.conf.KeyType, a.conf.APIKeyID, a.conf.APIKey, time.Now()) {
		req.Header.Set(k, v)
	}

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return nil, true, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, true, err
	}

	switch {
	case resp.StatusCode == http.StatusOK:
		return raw, false, nil
	case resp.StatusCode == http.StatusUnauthorized:
		return nil, false, fmt.Errorf("authentication failed (401): check api_key_id, api_key and key_type")
	case resp.StatusCode == http.StatusPaymentRequired:
		return nil, false, fmt.Errorf("unlicensed (402): the tenant license does not include this API")
	case resp.StatusCode == http.StatusForbidden:
		return nil, false, fmt.Errorf("forbidden (403): the API key role lacks permission for %s", path)
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return nil, true, fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncate(raw, 300))
	default:
		return nil, false, fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncate(raw, 300))
	}
}

// authHeaders builds the Cortex XDR authentication headers. Advanced keys send
// sha256(key + nonce + timestamp) with the nonce and timestamp, which Cortex
// uses to reject replays; standard keys send the key as-is.
func authHeaders(keyType, keyID, key string, now time.Time) map[string]string {
	if keyType == KeyTypeStandard {
		return map[string]string{
			"x-xdr-auth-id": keyID,
			"Authorization": key,
		}
	}
	nonce := randomNonce(64)
	ts := strconv.FormatInt(now.Unix()*1000, 10)
	sum := sha256.Sum256([]byte(key + nonce + ts))
	return map[string]string{
		"x-xdr-timestamp": ts,
		"x-xdr-nonce":     nonce,
		"x-xdr-auth-id":   keyID,
		"Authorization":   hex.EncodeToString(sum[:]),
	}
}

const nonceAlphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

func randomNonce(n int) string {
	b := make([]byte, n)
	max := big.NewInt(int64(len(nonceAlphabet)))
	for i := range b {
		idx, err := rand.Int(rand.Reader, max)
		if err != nil {
			panic(fmt.Sprintf("cortex_xdr: crypto/rand failed: %v", err))
		}
		b[i] = nonceAlphabet[idx.Int64()]
	}
	return string(b)
}

// ship forwards one record. It returns false if the adapter should stop.
func (a *CortexXDRAdapter) ship(f feed, item utils.Dict, tsMs int64) bool {
	if tsMs <= 0 {
		tsMs = time.Now().UnixMilli()
	}
	msg := &protocol.DataMessage{
		JsonPayload: item,
		EventType:   f.Name,
		TimestampMs: uint64(tsMs),
	}
	if err := a.uspClient.Ship(msg, shipTimeout); err != nil {
		if err == uspclient.ErrorBufferFull {
			a.conf.ClientOptions.OnWarning("cortex_xdr: stream falling behind")
			err = a.uspClient.Ship(msg, 1*time.Hour)
		}
		if err != nil {
			if err != uspclient.ErrorClosed {
				a.conf.ClientOptions.OnError(fmt.Errorf("cortex_xdr: Ship(): %v", err))
			}
			a.doStop.Set()
			return false
		}
	}
	return true
}

// extractItems pulls the record array out of {"reply": {"<key>": [...]}}.
func extractItems(raw []byte, replyKey string) ([]utils.Dict, error) {
	var envelope struct {
		Reply map[string]json.RawMessage `json:"reply"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, fmt.Errorf("invalid response JSON: %v", err)
	}
	if envelope.Reply == nil {
		return nil, fmt.Errorf("response has no reply object: %s", truncate(raw, 300))
	}
	arr, ok := envelope.Reply[replyKey]
	if !ok || len(arr) == 0 || string(arr) == "null" {
		return nil, nil
	}
	var records []map[string]interface{}
	if err := json.Unmarshal(arr, &records); err != nil {
		return nil, fmt.Errorf("reply.%s is not an array of objects: %v", replyKey, err)
	}
	out := make([]utils.Dict, 0, len(records))
	for _, r := range records {
		if r != nil {
			out = append(out, utils.Dict(r))
		}
	}
	return out, nil
}

// recordTimeMs returns the record's event time in epoch milliseconds, or 0.
func recordTimeMs(f feed, item utils.Dict) int64 {
	for _, field := range f.TimeFields {
		if ms, ok := toEpochMs(item[field]); ok {
			return ms
		}
	}
	return 0
}

// toEpochMs accepts a JSON number or numeric string in seconds or ms.
func toEpochMs(v interface{}) (int64, bool) {
	var n float64
	switch t := v.(type) {
	case float64:
		n = t
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			return 0, false
		}
		n = f
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(t), 64)
		if err != nil {
			return 0, false
		}
		n = f
	default:
		return 0, false
	}
	if n <= 0 {
		return 0, false
	}
	if n < 1e11 { // seconds
		n *= 1000
	}
	return int64(n), true
}

// recordID builds the dedupe identity of a record from its id fields, falling
// back to a content hash when none are present.
func recordID(f feed, item utils.Dict) string {
	parts := make([]string, 0, len(f.IDFields))
	found := false
	for _, k := range f.IDFields {
		s := scalarString(item[k])
		if s != "" {
			found = true
		}
		parts = append(parts, s)
	}
	if found {
		return strings.Join(parts, "|")
	}
	b, err := json.Marshal(item) // map keys marshal sorted, so this is stable
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func scalarString(v interface{}) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case json.Number:
		return t.String()
	case bool:
		return strconv.FormatBool(t)
	default:
		return fmt.Sprintf("%v", t)
	}
}

func truncate(b []byte, n int) string {
	s := strings.TrimSpace(string(b))
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
