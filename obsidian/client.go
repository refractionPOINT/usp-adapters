// Package usp_obsidian implements a USP adapter that collects activity events
// from Obsidian Security through its GraphQL API (getEvents).
//
// Obsidian normalizes activity from the SaaS services connected to it into a
// common event model. The adapter polls getEvents on a sliding processing-time
// window and ships each event to LimaCharlie in its original Obsidian JSON form;
// it does not reshape payloads.
package usp_obsidian

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

const (
	// DefaultURL is Obsidian's US GraphQL endpoint. EU and AU tenants use
	// https://api.obsec.eu/v1/gql and https://api.sy.obsec.io/v1/gql.
	DefaultURL = "https://api.obsec.io/v1/gql"

	// DefaultUserAgent is sent on every request. Obsidian's API front end
	// rejects Go's default User-Agent ("Go-http-client/1.1") with 403.
	DefaultUserAgent = "LimaCharlie-USP-Adapter-Obsidian/1.0"

	defaultPageSize        = 100
	maxPageSize            = 1000
	defaultPollInterval    = 1 * time.Minute
	defaultInitialLookback = 10 * time.Minute
	defaultSettleDelay     = 1 * time.Minute
	defaultDedupeTTL       = 24 * time.Hour
	dedupeBucketWindow     = 1 * time.Hour

	defaultMaxRetryAttempts = 3
	defaultRetryBaseDelay   = 5 * time.Second
	defaultMaxRetryDelay    = 30 * time.Second

	// maxResultsPerPoll bounds how far one cursor walk goes. Obsidian's
	// schema documents 1000 results as the most a non-bulk getEvents query
	// exports. Rather than depend on paging past that, a poll stops once it
	// has walked this many results and restarts the window from the newest
	// processedTime it reached -- so a large backlog is drained over several
	// back-to-back polls instead of one deep cursor walk.
	maxResultsPerPoll = 1000

	eventType   = "obsidian_event"
	shipTimeout = 10 * time.Second
)

// ObsidianConfig is the adapter configuration.
type ObsidianConfig struct {
	ClientOptions uspclient.ClientOptions `json:"client_options" yaml:"client_options"`

	// Token is an Obsidian API access token (Settings > API access tokens),
	// sent as "Authorization: Bearer <token>".
	Token string `json:"token" yaml:"token"`

	// URL is the GraphQL endpoint. Defaults to the US endpoint; set it for
	// EU (https://api.obsec.eu/v1/gql) or AU (https://api.sy.obsec.io/v1/gql).
	URL string `json:"url" yaml:"url"`

	// Query is an optional Obsidian DSL expression that further restricts
	// which events are collected, e.g. `service.name: "Salesforce"`. Empty
	// collects every event the token can see.
	Query string `json:"query" yaml:"query"`

	// UserAgent overrides the User-Agent header. Default DefaultUserAgent.
	UserAgent string `json:"user_agent" yaml:"user_agent"`

	// PageSize is the number of events requested per page. Default 100,
	// maximum 1000.
	PageSize int `json:"page_size" yaml:"page_size"`

	// PollInterval is the wait between polls once the adapter has caught up.
	// Default 1 minute.
	PollInterval time.Duration `json:"poll_interval" yaml:"poll_interval"`

	// InitialLookback is how far back (in processing time) the first poll
	// after start-up reaches. Default 10 minutes.
	InitialLookback time.Duration `json:"initial_lookback" yaml:"initial_lookback"`

	// SettleDelay keeps each poll's window this far behind now, giving events
	// Obsidian has just processed time to become searchable before the
	// adapter reads past them. Default 1 minute.
	SettleDelay time.Duration `json:"settle_delay" yaml:"settle_delay"`

	// DedupeTTL is how long an event id is remembered to suppress re-shipping
	// it. Default 24 hours.
	DedupeTTL time.Duration `json:"dedupe_ttl" yaml:"dedupe_ttl"`

	// Retry tuning for transient API failures.
	RetryBaseDelay   time.Duration `json:"retry_base_delay" yaml:"retry_base_delay"`
	MaxRetryDelay    time.Duration `json:"max_retry_delay" yaml:"max_retry_delay"`
	MaxRetryAttempts int           `json:"max_retry_attempts" yaml:"max_retry_attempts"`

	// now replaces time.Now in tests.
	now func() time.Time
}

// Validate checks the configuration and fills defaults.
func (c *ObsidianConfig) Validate() error {
	if err := c.ClientOptions.Validate(); err != nil {
		return fmt.Errorf("client_options: %v", err)
	}
	c.Token = strings.TrimSpace(c.Token)
	if c.Token == "" {
		return errors.New("missing token")
	}
	c.URL = strings.TrimSpace(c.URL)
	if c.URL == "" {
		c.URL = DefaultURL
	}
	c.UserAgent = strings.TrimSpace(c.UserAgent)
	if c.UserAgent == "" {
		c.UserAgent = DefaultUserAgent
	}
	if c.PageSize <= 0 {
		c.PageSize = defaultPageSize
	}
	if c.PageSize > maxPageSize {
		c.PageSize = maxPageSize
	}
	if c.PollInterval <= 0 {
		c.PollInterval = defaultPollInterval
	}
	if c.InitialLookback <= 0 {
		c.InitialLookback = defaultInitialLookback
	}
	if c.SettleDelay < 0 {
		return errors.New("settle_delay must not be negative")
	}
	if c.SettleDelay == 0 {
		c.SettleDelay = defaultSettleDelay
	}
	if c.DedupeTTL <= 0 {
		c.DedupeTTL = defaultDedupeTTL
	}
	if c.RetryBaseDelay <= 0 {
		c.RetryBaseDelay = defaultRetryBaseDelay
	}
	if c.MaxRetryDelay <= 0 {
		c.MaxRetryDelay = defaultMaxRetryDelay
	}
	if c.MaxRetryAttempts <= 0 {
		c.MaxRetryAttempts = defaultMaxRetryAttempts
	}
	if c.now == nil {
		c.now = time.Now
	}
	return nil
}

// uspSink is the subset of *uspclient.Client the adapter depends on, so tests
// can substitute an in-memory sink; *uspclient.Client satisfies it unchanged.
type uspSink interface {
	Ship(message *protocol.DataMessage, timeout time.Duration) error
	Drain(timeout time.Duration) error
	Close() ([]*protocol.DataMessage, error)
}

// ObsidianAdapter polls Obsidian getEvents and ships events to LimaCharlie.
type ObsidianAdapter struct {
	conf      ObsidianConfig
	uspClient uspSink
	client    *ObsidianClient
	deduper   utils.Deduper

	// since is the inclusive lower bound (processedTime) of the next poll.
	since time.Time

	chStopped chan struct{}
	wgSenders sync.WaitGroup
	doStop    *utils.Event

	closeOnce sync.Once
	closeErr  error

	ctx    context.Context
	cancel context.CancelFunc
}

// NewObsidianAdapter creates an Obsidian adapter wired to LimaCharlie.
func NewObsidianAdapter(ctx context.Context, conf ObsidianConfig) (*ObsidianAdapter, chan struct{}, error) {
	return newObsidianAdapter(ctx, conf, nil)
}

// newObsidianAdapter is the implementation behind NewObsidianAdapter. When sink
// is non-nil it replaces the real LimaCharlie client -- the seam tests use to
// capture shipped events.
func newObsidianAdapter(ctx context.Context, conf ObsidianConfig, sink uspSink) (*ObsidianAdapter, chan struct{}, error) {
	if err := conf.Validate(); err != nil {
		return nil, nil, err
	}

	window := dedupeBucketWindow
	if window > conf.DedupeTTL {
		window = conf.DedupeTTL
	}
	deduper, err := utils.NewLocalDeduper(window, conf.DedupeTTL)
	if err != nil {
		return nil, nil, fmt.Errorf("obsidian: deduper: %v", err)
	}

	a := &ObsidianAdapter{
		conf:    conf,
		deduper: deduper,
		since:   conf.now().Add(-conf.InitialLookback),
		doStop:  utils.NewEvent(),
	}
	// The request context is independent of ctx (which only scopes the USP
	// client's construction, as in the other adapters) and is cancelled by
	// Close so an in-flight request does not delay shutdown.
	a.ctx, a.cancel = context.WithCancel(context.Background())

	if sink != nil {
		a.uspClient = sink
	} else {
		uspClient, err := uspclient.NewClient(ctx, conf.ClientOptions)
		if err != nil {
			deduper.Close()
			a.cancel()
			return nil, nil, err
		}
		a.uspClient = uspClient
	}

	a.client = NewObsidianClient(conf.URL, conf.Token, conf.UserAgent)
	a.chStopped = make(chan struct{})

	a.conf.ClientOptions.DebugLog(fmt.Sprintf("obsidian: polling %s", conf.URL))
	a.wgSenders.Add(1)
	go a.run()

	go func() {
		a.wgSenders.Wait()
		close(a.chStopped)
	}()

	return a, a.chStopped, nil
}

// Close stops the adapter. It is idempotent: repeated calls return the result
// of the first.
func (a *ObsidianAdapter) Close() error {
	defer utils.StopBlockedProducers(a.uspClient)()
	a.closeOnce.Do(func() {
		a.conf.ClientOptions.DebugLog("obsidian: closing")
		a.doStop.Set()
		a.cancel()
		a.wgSenders.Wait()
		err1 := a.uspClient.Drain(1 * time.Minute)
		_, err2 := utils.CloseUSP(a.uspClient, a.conf.ClientOptions)
		a.client.Close()
		a.deduper.Close()
		if err1 != nil {
			a.closeErr = err1
		} else {
			a.closeErr = err2
		}
	})
	return a.closeErr
}

// run polls until the adapter is stopped. While a backlog remains it polls back
// to back; once caught up it waits PollInterval between polls.
func (a *ObsidianAdapter) run() {
	defer a.wgSenders.Done()
	defer a.conf.ClientOptions.DebugLog("obsidian: poller stopped")

	for !a.doStop.IsSet() {
		if a.poll() {
			if a.doStop.WaitFor(a.conf.PollInterval) {
				return
			}
		}
	}
}

// poll walks one processing-time window, [since, now-SettleDelay), oldest
// first, following the cursor while hasMoreResults is true. It returns true
// when the adapter has caught up (or hit an error) and should wait before the
// next poll, false when more data is pending and it should poll again now.
//
// The window's lower bound only moves forward to a processedTime the adapter
// has already shipped through, and the bound is inclusive, so a poll cut short
// by an error, the per-poll result cap, or a restart of the cursor never skips
// an event; any events re-read at the boundary are suppressed by the deduper.
func (a *ObsidianAdapter) poll() bool {
	until := a.conf.now().Add(-a.conf.SettleDelay)
	if !until.After(a.since) {
		return true
	}

	newest := a.since // newest processedTime seen in this walk
	nSeen, nShipped := 0, 0
	cursors := map[string]bool{}
	req := eventsRequest{
		Since: a.since,
		Until: until,
		Limit: a.conf.PageSize,
		Query: a.conf.Query,
	}
	defer func() {
		a.conf.ClientOptions.DebugLog(fmt.Sprintf(
			"obsidian: poll [%s, %s) seen=%d shipped=%d",
			req.Since.Format(time.RFC3339), until.Format(time.RFC3339), nSeen, nShipped))
	}()

	for !a.doStop.IsSet() {
		page, ok := a.fetchPage(req)
		if !ok {
			a.advanceTo(newest)
			return true
		}
		for _, msg := range page.PartialErrors {
			a.conf.ClientOptions.OnWarning(fmt.Sprintf("obsidian: partial GraphQL error (data kept): %s", msg))
		}

		for _, ev := range page.Events {
			nSeen++
			if t, ok := parseTimestamp(ev.FindOneString("processedTime")); ok && t.After(newest) {
				newest = t
			}
			if a.deduper.CheckAndAdd(dedupeKey(ev)) {
				continue
			}
			if !a.ship(ev) {
				return true
			}
			nShipped++
		}

		if !page.HasMoreResults {
			// The whole window has been read.
			a.since = until
			return true
		}
		if page.Cursor == "" {
			a.conf.ClientOptions.OnWarning("obsidian: hasMoreResults is true but no cursor was returned; resuming from the newest event seen")
			a.advanceTo(newest)
			return true
		}
		if cursors[page.Cursor] {
			a.conf.ClientOptions.OnWarning("obsidian: repeated pagination cursor; resuming from the newest event seen")
			a.advanceTo(newest)
			return true
		}
		cursors[page.Cursor] = true

		if nSeen >= maxResultsPerPoll && newest.After(a.since) {
			// Restart the window from the newest event seen rather than
			// paging deeper; poll again immediately.
			a.since = newest
			return false
		}
		req.Token = page.Cursor
	}
	a.advanceTo(newest)
	return true
}

// advanceTo moves the window's lower bound forward to t, never backward.
func (a *ObsidianAdapter) advanceTo(t time.Time) {
	if t.After(a.since) {
		a.since = t
	}
}

// fetchPage requests one page, retrying transient failures with exponential
// backoff. It returns false when the poll should be abandoned.
//
// Source-side errors -- including a rejected token -- are reported through
// OnWarning and never stop the adapter: the cloud-sensor host treats OnError
// as fatal and relaunches (then eventually disables) the adapter, which cannot
// fix a problem on Obsidian's side. The adapter keeps polling, so a restored
// token or endpoint heals on its own. Only a failure to deliver to LimaCharlie
// (see ship) is fatal.
func (a *ObsidianAdapter) fetchPage(req eventsRequest) (*eventsPage, bool) {
	var err error
	for attempt := 0; attempt < a.conf.MaxRetryAttempts; attempt++ {
		if a.doStop.IsSet() {
			return nil, false
		}
		var page *eventsPage
		page, err = a.client.GetEvents(a.ctx, req)
		if err == nil {
			return page, true
		}
		if a.doStop.IsSet() {
			return nil, false
		}
		if isAuthError(err) {
			a.conf.ClientOptions.OnWarning(fmt.Sprintf(
				"obsidian: token rejected (%v); check the token is active and that url matches the tenant's region", err))
			return nil, false
		}
		if !isTransientError(err) {
			a.conf.ClientOptions.OnWarning(fmt.Sprintf("obsidian: request failed (skipping this poll): %v", err))
			return nil, false
		}
		if attempt+1 >= a.conf.MaxRetryAttempts {
			break
		}
		delay := a.conf.RetryBaseDelay * time.Duration(1<<attempt)
		if delay > a.conf.MaxRetryDelay {
			delay = a.conf.MaxRetryDelay
		}
		a.conf.ClientOptions.OnWarning(fmt.Sprintf(
			"obsidian: transient error (attempt %d/%d), retrying in %v: %v",
			attempt+1, a.conf.MaxRetryAttempts, delay, err))
		if a.doStop.WaitFor(delay) {
			return nil, false
		}
	}
	a.conf.ClientOptions.OnWarning(fmt.Sprintf(
		"obsidian: failed after %d attempts (skipping this poll): %v", a.conf.MaxRetryAttempts, err))
	return nil, false
}

// ship forwards one event to LimaCharlie. It returns false if the adapter
// should stop (an unrecoverable delivery error).
func (a *ObsidianAdapter) ship(ev utils.Dict) bool {
	msg := &protocol.DataMessage{
		JsonPayload: ev,
		EventType:   eventType,
		TimestampMs: a.eventTime(ev),
	}
	err := a.uspClient.Ship(msg, shipTimeout)
	if err == uspclient.ErrorBufferFull {
		a.conf.ClientOptions.OnWarning("obsidian: stream falling behind")
		err = a.uspClient.Ship(msg, 1*time.Hour)
	}
	if err == nil {
		return true
	}
	if err != uspclient.ErrorClosed {
		a.conf.ClientOptions.OnError(fmt.Errorf("obsidian: Ship(): %v", err))
	}
	a.doStop.Set()
	return false
}

// eventTime is the event's own time (datetime), falling back to processedTime
// and then to now.
func (a *ObsidianAdapter) eventTime(ev utils.Dict) uint64 {
	for _, field := range []string{"datetime", "processedTime"} {
		if t, ok := parseTimestamp(ev.FindOneString(field)); ok {
			return uint64(t.UnixMilli())
		}
	}
	return uint64(a.conf.now().UnixMilli())
}

// dedupeKey is the event's Obsidian id, or a content hash if it has none.
func dedupeKey(ev utils.Dict) string {
	if id := ev.FindOneString("id"); id != "" {
		return "id:" + id
	}
	b, _ := json.Marshal(ev)
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func parseTimestamp(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}
