package usp_sentinelone

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

const (
	maxRetryAttempts = 3
	baseRetryDelay   = 5 * time.Second
	maxRetryDelay    = 30 * time.Second

	agentsEndpoint            = "/web/api/v2.1/agents"
	agentsEventType           = "agents"
	agentsPageLimit           = "1000"
	defaultAgentsPollInterval = 15 * time.Minute

	// s1TimeFormat is the timestamp layout the Management API emits and
	// accepts in createdAt/updatedAt style fields and filters.
	s1TimeFormat = "2006-01-02T15:04:05.999999Z"
)

// isTransientError determines if an error is transient and should be retried.
// Transient errors include:
// - HTTP 5xx server errors (500, 502, 503, 504)
// - HTTP 429 Too Many Requests (rate limiting)
// - Network errors (timeouts, connection refused, etc.)
func isTransientError(err error) bool {
	if err == nil {
		return false
	}

	// Check for HTTPError type which contains the status code directly
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		// 5xx errors are transient server errors
		if httpErr.StatusCode >= 500 && httpErr.StatusCode <= 599 {
			return true
		}
		// 429 is rate limiting - transient
		if httpErr.StatusCode == http.StatusTooManyRequests {
			return true
		}
		// 4xx errors (except 429) are permanent - bad request, auth failure, etc.
		return false
	}

	// GraphQL errors arrive in a 200 and do not say whether the query was
	// rejected or failed while executing, which is often transient. Retry
	// them: a persistent one is reported every interval without stopping the
	// adapter's other feeds. Checked before the string matching below so the
	// server's message text cannot change the outcome.
	var gqlErr *GraphQLError
	if errors.As(err, &gqlErr) {
		return true
	}

	// Network-related errors are typically transient
	errStr := err.Error()

	// A missing/malformed protocol scheme means the base URL itself is empty or
	// malformed (e.g. a domain with no https:// prefix): a permanent
	// misconfiguration that retrying can never fix. Check this before the
	// generic "failed to execute request" catch-all, which the SDK wraps such
	// errors in.
	if strings.Contains(errStr, "unsupported protocol scheme") || strings.Contains(errStr, "missing protocol scheme") {
		return false
	}

	if strings.Contains(errStr, "failed to execute request") || strings.Contains(errStr, "failed to read response") {
		// This could be timeout, connection refused, DNS failure, a connection
		// lost halfway through the response, etc.
		return true
	}

	// Context cancellation is not transient (intentional shutdown)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	return false
}

// uspSink is the subset of *uspclient.Client the adapter depends on.
// Expressing it as an interface lets tests substitute an in-memory sink for
// the real LimaCharlie client; *uspclient.Client satisfies it unchanged.
type uspSink interface {
	Ship(message *protocol.DataMessage, timeout time.Duration) error
	Drain(timeout time.Duration) error
	Close() ([]*protocol.DataMessage, error)
}

type SentinelOneAdapter struct {
	conf       SentinelOneConfig
	uspClient  uspSink
	httpClient *http.Client
	s1Client   *SentinelOneClient
	urls       []string

	chStopped chan struct{}
	wgSenders sync.WaitGroup
	doStop    *utils.Event

	ctx context.Context

	// deliverCtx ends the wait for acknowledgements of a lookback delivery.
	deliverCtx   context.Context
	stopDelivery context.CancelFunc
}

type SentinelOneConfig struct {
	// Lookback is set by an embedding host, never by configuration. It makes
	// every start re-read a recent window and drop the records of it that were
	// already delivered, so a restart does not skip records. Without it, a
	// start begins at StartTime, or at the current time. The agents inventory
	// is not affected: every start ships it in full.
	Lookback *utils.LookbackConfig `json:"-" yaml:"-"`

	ClientOptions       uspclient.ClientOptions `json:"client_options" yaml:"client_options"`
	Domain              string                  `json:"domain" yaml:"domain"`
	APIKey              string                  `json:"api_key" yaml:"api_key"`
	URLs                string                  `json:"urls" yaml:"urls"`
	StartTime           string                  `json:"start_time" yaml:"start_time"`
	TimeBetweenRequests time.Duration           `json:"time_between_requests" yaml:"time_between_requests"`
	RetryBaseDelay      time.Duration           `json:"retry_base_delay" yaml:"retry_base_delay"`
	MaxRetryDelay       time.Duration           `json:"max_retry_delay" yaml:"max_retry_delay"`
	MaxRetryAttempts    int                     `json:"max_retry_attempts" yaml:"max_retry_attempts"`

	// SiteIDs / AccountIDs scope every API request to the given SentinelOne
	// sites / accounts (comma-separated numeric ids, sent as the standard
	// siteIds / accountIds query filters). Use them with a console-wide or
	// MSP/partner token to pull in a single tenant instead of every tenant
	// the token can see. Empty means no scoping (current behavior).
	SiteIDs    string `json:"site_ids" yaml:"site_ids"`
	AccountIDs string `json:"account_ids" yaml:"account_ids"`

	// CollectAgents, when true, also polls the agent (endpoint) inventory and
	// ships one "agents" record per agent, re-shipping a record whenever its
	// updatedAt changes. Combined with the site/account scoping above this
	// pulls a tenant's endpoints into LimaCharlie as individual sensors even
	// before they produce any threat/alert/activity telemetry.
	// Decommissioned agents are excluded so historical registrations do not
	// create dead sensors.
	CollectAgents      bool          `json:"collect_agents" yaml:"collect_agents"`
	AgentsPollInterval time.Duration `json:"agents_poll_interval" yaml:"agents_poll_interval"`

	// CollectUnifiedAlerts, when true, also polls the Unified Alert
	// Management (UAM) GraphQL API and ships one "unified_alerts" record per
	// alert. UAM is where alerts from every SentinelOne product land
	// (Singularity Identity/ITDR, Cloud, STAR custom rules, third-party
	// sources, as well as EDR), several of which the REST endpoints above
	// never return. Polling is incremental on the alert's createdAt and honors
	// the site/account scoping above.
	CollectUnifiedAlerts bool `json:"collect_unified_alerts" yaml:"collect_unified_alerts"`
	// UnifiedAlertsProducts limits UAM collection to alerts whose
	// detectionSource.product is one of these comma-separated values (for
	// example "Identity" for Singularity Identity alerts). Empty collects
	// alerts from every product.
	UnifiedAlertsProducts string `json:"unified_alerts_products" yaml:"unified_alerts_products"`
	// UnifiedAlertsDelay is how far behind the current time each UAM poll
	// window ends. Alerts become searchable some time after they are created,
	// so a window that ended at the current time would miss alerts that were
	// still being indexed. Defaults to 5 minutes.
	UnifiedAlertsDelay time.Duration `json:"unified_alerts_delay" yaml:"unified_alerts_delay"`
}

func (c *SentinelOneConfig) Validate() error {
	if err := c.Lookback.Validate(); err != nil {
		return err
	}
	if err := c.ClientOptions.Validate(); err != nil {
		return fmt.Errorf("client_options: %v", err)
	}
	if c.Domain == "" {
		return errors.New("missing domain")
	}
	if c.APIKey == "" {
		return errors.New("missing api_key")
	}
	if _, err := time.Parse(s1TimeFormat, c.StartTime); c.StartTime != "" && err != nil {
		return fmt.Errorf("invalid start_time: %v", err)
	}
	if !c.CollectUnifiedAlerts && strings.TrimSpace(c.UnifiedAlertsProducts) != "" {
		return errors.New("unified_alerts_products requires collect_unified_alerts")
	}
	if c.UnifiedAlertsDelay < 0 {
		return errors.New("unified_alerts_delay must not be negative")
	}
	c.applyDefaults()
	return nil
}

// applyDefaults fills unset knobs and normalizes inputs, including the Domain
// (prefixing https:// and trimming a trailing slash). It runs both from
// Validate() and from the constructor, because the general adapter runner
// constructs the adapter without calling Validate(); normalizing here ensures
// the base URL is well-formed on every launch path.
func (c *SentinelOneConfig) applyDefaults() {
	if c.Domain != "" {
		// A bare domain ("example.sentinelone.net") gets the https:// scheme the
		// SDK needs to build a usable base URL. Only add it when no scheme is
		// present so an explicit scheme (e.g. an http:// endpoint) is preserved
		// rather than turned into "https://http://...".
		if !strings.Contains(c.Domain, "://") {
			c.Domain = "https://" + c.Domain
		}
		c.Domain = strings.TrimSuffix(c.Domain, "/")
	}
	if c.TimeBetweenRequests == 0 {
		c.TimeBetweenRequests = 1 * time.Minute
	}
	if c.RetryBaseDelay == 0 {
		c.RetryBaseDelay = baseRetryDelay
	}
	if c.MaxRetryDelay == 0 {
		c.MaxRetryDelay = maxRetryDelay
	}
	if c.MaxRetryAttempts == 0 {
		c.MaxRetryAttempts = maxRetryAttempts
	}
	c.SiteIDs = normalizeCSV(c.SiteIDs)
	c.AccountIDs = normalizeCSV(c.AccountIDs)
	if c.AgentsPollInterval == 0 {
		c.AgentsPollInterval = defaultAgentsPollInterval
	}
	c.UnifiedAlertsProducts = normalizeCSV(c.UnifiedAlertsProducts)
	if c.UnifiedAlertsDelay <= 0 {
		c.UnifiedAlertsDelay = defaultUnifiedAlertsDelay
	}
}

// normalizeCSV trims whitespace around a comma-separated list's elements and
// drops empty ones, so " 123, 456 " serializes as the "123,456" the API
// expects.
func normalizeCSV(s string) string {
	if s == "" {
		return ""
	}
	parts := []string{}
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			parts = append(parts, p)
		}
	}
	return strings.Join(parts, ",")
}

func NewSentinelOneAdapter(ctx context.Context, conf SentinelOneConfig) (*SentinelOneAdapter, chan struct{}, error) {
	return newSentinelOneAdapter(ctx, conf, nil)
}

// newSentinelOneAdapter is the implementation behind NewSentinelOneAdapter.
// When sink is non-nil it is used in place of a real LimaCharlie client -- the
// seam tests use to capture shipped events.
func newSentinelOneAdapter(ctx context.Context, conf SentinelOneConfig, sink uspSink) (*SentinelOneAdapter, chan struct{}, error) {
	// Ensure defaults are set (these may not be set if Validate() wasn't called,
	// e.g. when launched through the general adapter runner). applyDefaults also
	// normalizes the Domain into a well-formed base URL.
	conf.applyDefaults()

	// Fail fast on the essentials the general adapter runner never validates.
	// Without these the SDK builds a malformed base URL and every request fails
	// with a cryptic "unsupported protocol scheme" that retries forever. We
	// don't call full Validate() here because it also validates ClientOptions,
	// which the test seam and some launch paths don't populate.
	if conf.Domain == "" {
		return nil, nil, errors.New("missing domain")
	}
	if conf.APIKey == "" {
		return nil, nil, errors.New("missing api_key")
	}
	if err := conf.Lookback.Validate(); err != nil {
		return nil, nil, err
	}

	a := &SentinelOneAdapter{
		conf:     conf,
		ctx:      ctx,
		doStop:   utils.NewEvent(),
		s1Client: NewSentinelOneClient(conf.Domain, conf.APIKey),
	}

	if sink != nil {
		a.uspClient = sink
	} else {
		uspClient, err := uspclient.NewClient(ctx, conf.ClientOptions)
		if err != nil {
			return nil, nil, err
		}
		a.uspClient = uspClient
	}
	if _, ok := a.uspClient.(receiptSink); conf.Lookback != nil && !ok {
		return nil, nil, uspclient.ErrorReceiptUnavailable
	}
	a.deliverCtx, a.stopDelivery = context.WithCancel(ctx)

	a.httpClient = &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			Dial: (&net.Dialer{
				Timeout: 10 * time.Second,
			}).Dial,
		},
	}

	a.chStopped = make(chan struct{})

	// Set sane default for the content types.
	if a.conf.URLs == "" {
		a.urls = append(a.urls, defaultURLs...)
	} else {
		for _, s := range strings.Split(a.conf.URLs, ",") {
			s = strings.TrimSpace(s)
			if s != "" {
				a.urls = append(a.urls, s)
			}
		}
	}
	for i, url := range a.urls {
		if !strings.HasPrefix(url, "/") {
			url = "/" + url
		}
		a.urls[i] = url
	}

	nCollecting := 0
	for _, ct := range a.urls {
		if ct == "" {
			continue
		}
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("starting to fetch %s events", ct))

		nCollecting++

		a.wgSenders.Add(1)
		go a.fetchEvents(ct)
	}

	if a.conf.CollectAgents {
		a.conf.ClientOptions.DebugLog("starting to fetch the agents inventory")
		nCollecting++
		a.wgSenders.Add(1)
		go a.fetchAgents()
	}

	if a.conf.CollectUnifiedAlerts {
		// One independent poller per product, each with its own window, so a
		// failing product filter never holds back or re-ships the others.
		products := []string{""}
		if a.conf.UnifiedAlertsProducts != "" {
			products = uniqueStrings(strings.Split(a.conf.UnifiedAlertsProducts, ","))
		}
		for _, product := range products {
			a.conf.ClientOptions.DebugLog(fmt.Sprintf("starting to fetch unified alerts (product=%q)", product))
			nCollecting++
			a.wgSenders.Add(1)
			go a.fetchUnifiedAlerts(product)
		}
	}

	if nCollecting == 0 {
		a.Close()
		return nil, nil, errors.New("no content types specified")
	}

	go func() {
		a.wgSenders.Wait()
		close(a.chStopped)
	}()

	return a, a.chStopped, nil
}

func (a *SentinelOneAdapter) Close() error {
	defer utils.StopBlockedProducers(a.uspClient)()
	// Same grace for a lookback delivery waiting for its acknowledgements. The
	// records it gives up on are not remembered, so the next start repeats them.
	defer a.stopDelivery()
	defer time.AfterFunc(10*time.Second, a.stopDelivery).Stop()
	a.conf.ClientOptions.DebugLog("closing")
	a.doStop.Set()
	a.wgSenders.Wait()
	err1 := a.uspClient.Drain(1 * time.Minute)
	_, err2 := utils.CloseUSP(a.uspClient, a.conf.ClientOptions)
	a.httpClient.CloseIdleConnections()

	if err1 != nil {
		return err1
	}

	return err2
}

func (a *SentinelOneAdapter) fetchEvents(endpoint string) {
	defer a.wgSenders.Done()
	defer a.conf.ClientOptions.DebugLog("fetching of events exiting")

	// Make the last component of the endpoint the event type.
	ets := strings.Split(endpoint, "/")
	eventType := ets[len(ets)-1]
	isFirstRun := true
	lastCreatedAt := ""
	isDataFound := false
	answered := false
	a.conf.Lookback.Observe(utils.LookbackObservation{Starts: 1})
	for isFirstRun || isDataFound || !a.doStop.WaitFor(a.conf.TimeBetweenRequests) {
		isDataFound = false
		qValues := url.Values{}
		now := time.Now().UTC()
		isInitialRead := isFirstRun
		if a.conf.Lookback != nil && slices.Contains(defaultURLs, endpoint) {
			qValues.Set("limit", lookbackPageLimit)
		}
		if isFirstRun {
			start := a.conf.StartTime
			if start == "" {
				start = a.firstStart(now, 15*time.Second).Format(s1TimeFormat)
			}
			lastCreatedAt = start
			end := now.Format(s1TimeFormat)
			qValues.Set("createdAt__gte", start)
			qValues.Set("createdAt__lte", end)
		} else {
			qValues.Set("createdAt__gt", lastCreatedAt)
			qValues.Set("createdAt__lte", now.Format(s1TimeFormat))
		}
		isFirstRun = false
		nextPage := ""
		nFetched := 0
		latestCreatedAt := lastCreatedAt
		for !a.doStop.IsSet() {
			if nextPage != "" {
				qValues.Set("cursor", nextPage)
			}

			resp, keepRunning := a.getWithRetry(&answered, endpoint, qValues)
			if !keepRunning {
				return
			}
			if resp == nil {
				// Retain the cursor and original time bounds until this
				// continuation succeeds, even after a retry budget is spent.
				if a.doStop.WaitFor(a.conf.TimeBetweenRequests) {
					return
				}
				continue
			}
			nextPage = resp.NextPageCursor()
			a.conf.Lookback.Observe(utils.LookbackObservation{Fetched: uint64(len(resp.Data))})
			var replay []utils.ReplayEvent
			for _, event := range resp.Data {
				isDataFound = true
				nFetched++

				// The creeatedAt field varies per data source, but it's always either at the root
				// or one level deep. So look for both.
				eventCreatedAt, _ := getTimestampElement(event, "createdAt")
				var ts uint64
				if eventCreatedAt != "" {
					if it, err := time.Parse(s1TimeFormat, eventCreatedAt); err == nil {
						ts = uint64(it.UnixMilli())
					} else {
						eventCreatedAt = ""
					}
				}
				if eventCreatedAt == "" {
					a.conf.ClientOptions.OnError(fmt.Errorf("createdAt not found in event: %v", event))
					now = time.Now()
					ts = uint64(now.UnixMilli())
				}

				msg := &protocol.DataMessage{
					EventType:   eventType,
					JsonPayload: event,
					TimestampMs: ts,
				}
				if a.conf.Lookback != nil {
					replay = append(replay, a.replayEvent(endpoint, event, msg))
				} else if !a.ship(msg) {
					return
				}
				// A local timestamp used for shipping cannot advance source progress.
				if eventCreatedAt == "" {
					continue
				}
				candidate, _ := time.Parse(s1TimeFormat, eventCreatedAt)
				if previous, err := time.Parse(s1TimeFormat, latestCreatedAt); err != nil || candidate.After(previous) {
					latestCreatedAt = eventCreatedAt
				}
			}
			if a.conf.Lookback != nil && !a.deliver(replay) {
				return
			}
			if nextPage == "" {
				lastCreatedAt = latestCreatedAt
				if isInitialRead {
					a.conf.Lookback.Observe(utils.LookbackObservation{Completed: 1})
				}
				break
			}
		}

		a.conf.ClientOptions.DebugLog(fmt.Sprintf("fetched %d events", nFetched))
	}
}

// applyScope restricts a request to the configured sites/accounts. Every
// Management API list endpoint accepts the same siteIds/accountIds filters.
// It is called from getWithRetry — the single chokepoint every REST request
// goes through — so a future REST feed cannot forget the tenant scoping. The
// GraphQL unified alerts feed scopes its requests in unifiedAlertsRequest.
func (a *SentinelOneAdapter) applyScope(qValues url.Values) {
	if a.conf.SiteIDs != "" {
		qValues.Set("siteIds", a.conf.SiteIDs)
	}
	if a.conf.AccountIDs != "" {
		qValues.Set("accountIds", a.conf.AccountIDs)
	}
}

// ship forwards one record to LimaCharlie, absorbing backpressure. It returns
// false when delivery failed for good; the adapter is stopping at that point.
func (a *SentinelOneAdapter) ship(msg *protocol.DataMessage) bool {
	err := a.uspClient.Ship(msg, 10*time.Second)
	if err == uspclient.ErrorBufferFull {
		if a.conf.ClientOptions.OnWarning != nil {
			a.conf.ClientOptions.OnWarning("stream falling behind")
		}
		err = a.uspClient.Ship(msg, 1*time.Hour)
	}
	if err != nil {
		if a.conf.ClientOptions.OnError != nil && err != uspclient.ErrorClosed {
			a.conf.ClientOptions.OnError(fmt.Errorf("Ship(): %v", err))
		}
		a.doStop.Set()
		return false
	}
	return true
}

// getWithRetry fetches one page, retrying transient errors with exponential
// backoff. The bool result is false when the calling goroutine should exit:
// the adapter is stopping, or a permanent error (auth failure, bad request)
// stopped it. A (nil, true) result means the retries were exhausted and the
// caller should retain its query and retry the same page next interval.
// answered is the feed's, see callWithRetry.
func (a *SentinelOneAdapter) getWithRetry(answered *bool, endpoint string, qValues url.Values) (*SentinelOnePagedData, bool) {
	a.applyScope(qValues)
	a.conf.ClientOptions.DebugLog(fmt.Sprintf("fetching from %s?%s", endpoint, qValues.Encode()))

	var resp *SentinelOnePagedData
	ok, keepRunning := a.callWithRetry(answered, "GetFromAPI()", func() error {
		var err error
		resp, err = a.s1Client.GetFromAPI(a.ctx, endpoint, qValues)
		return err
	})
	if !ok {
		return nil, keepRunning
	}
	return resp, true
}

// callWithRetry runs one API call, retrying transient errors with exponential
// backoff. ok is true when the call succeeded. keepRunning is false when the
// calling goroutine should exit: the adapter is stopping, or a permanent error
// (auth failure, bad request) stopped it. (false, true) means the retries were
// exhausted and the caller should retain its query and retry next interval.
//
// answered belongs to the calling feed and is set by its first successful call.
// From then on the feed has progress to lose, so exhausted retries are reported
// as advisory: an embedder that restarted the adapter instead would begin again
// at the configured start_time, or at "now" without one, and skip the records of
// the outage. A feed that was never answered may be misconfigured (a wrong
// domain, for example), so its report stays an ordinary error.
func (a *SentinelOneAdapter) callWithRetry(answered *bool, name string, call func() error) (ok bool, keepRunning bool) {
	var err error
	for attempt := 0; attempt < a.conf.MaxRetryAttempts; attempt++ {
		if a.doStop.IsSet() {
			return false, false
		}

		err = call()
		if err == nil {
			*answered = true
			return true, true
		}
		a.conf.Lookback.Observe(utils.LookbackObservation{Failures: 1, Failure: utils.LookbackFailureRequest})

		// Check if this is a transient error worth retrying
		if !isTransientError(err) {
			// Permanent error (auth failure, bad request, etc.) - stop the adapter
			if a.conf.ClientOptions.OnError != nil {
				a.conf.ClientOptions.OnError(fmt.Errorf("%s: %v", name, err))
			}
			a.doStop.Set()
			return false, false
		}

		// Transient error - log and retry with exponential backoff
		// Only retry if we haven't exhausted all attempts
		if attempt+1 >= a.conf.MaxRetryAttempts {
			break // Exit retry loop, will be handled below
		}

		// Exponential backoff: baseDelay * 2^attempt, capped at MaxRetryDelay
		retryDelay := a.conf.RetryBaseDelay * time.Duration(1<<attempt)
		if retryDelay > a.conf.MaxRetryDelay {
			retryDelay = a.conf.MaxRetryDelay
		}
		if a.conf.ClientOptions.OnWarning != nil {
			a.conf.ClientOptions.OnWarning(fmt.Sprintf(
				"transient error (attempt %d/%d), waiting %v before retry: %v",
				attempt+1, a.conf.MaxRetryAttempts, retryDelay, err))
		}

		// Wait before retry, but respect doStop
		if a.doStop.WaitFor(retryDelay) {
			return false, false
		}
	}

	// Retries exhausted; report the error but let the caller try again on the
	// next interval (don't stop the entire adapter for persistent transient
	// errors).
	if a.conf.ClientOptions.OnError != nil {
		err = fmt.Errorf("%s: failed after %d attempts: %v", name, a.conf.MaxRetryAttempts, err)
		if *answered {
			err = utils.PersistentVendorFailure(err)
		}
		a.conf.ClientOptions.OnError(err)
	}
	return false, true
}

// fetchAgents polls the agent (endpoint) inventory and ships one "agents"
// record per agent, re-shipping a record whenever its updatedAt changes. The
// first poll walks the full inventory, which is what imports a tenant's
// existing endpoints into LimaCharlie as individual sensors; later polls only
// ship agents that changed. Decommissioned agents are filtered out so
// historical registrations don't materialize as dead sensors.
func (a *SentinelOneAdapter) fetchAgents() {
	defer a.wgSenders.Done()
	defer a.conf.ClientOptions.DebugLog("fetching of agents inventory exiting")

	// Last shipped updatedAt per agent, to only ship changes. Replaced by the
	// walk's own map after every completed walk so agents that left the
	// inventory (deleted, decommissioned, moved out of scope) don't accumulate
	// forever.
	shippedAgents := map[string]string{}

	answered := false
	isFirstRun := true
	for isFirstRun || !a.doStop.WaitFor(a.conf.AgentsPollInterval) {
		isFirstRun = false
		nFetched := 0
		nShipped := 0
		seenAgents := make(map[string]string, len(shippedAgents))
		completedWalk := false

		qValues := url.Values{}
		qValues.Set("limit", agentsPageLimit)
		qValues.Set("isDecommissioned", "false")
		for !a.doStop.IsSet() {
			resp, keepRunning := a.getWithRetry(&answered, agentsEndpoint, qValues)
			if !keepRunning {
				return
			}
			if resp == nil {
				// Retries exhausted; abandon this poll, try again next interval.
				break
			}

			for _, agent := range resp.Data {
				nFetched++
				// The numeric id is the stable identity (same namespace the
				// threats/alerts/activities events carry); fall back to the
				// agent uuid so a missing id doesn't degrade to re-shipping
				// the record every poll.
				agentID, _ := agent["id"].(string)
				if agentID == "" {
					agentID, _ = agent["uuid"].(string)
				}
				updatedAt, _ := agent["updatedAt"].(string)
				if agentID != "" {
					seenAgents[agentID] = updatedAt
					// Distinguish "never shipped" from "shipped with this
					// exact updatedAt": a missing updatedAt must not read as
					// already-shipped just because both are "".
					if prev, ok := shippedAgents[agentID]; ok && prev == updatedAt {
						continue
					}
				}

				var ts uint64
				if t, err := time.Parse(s1TimeFormat, updatedAt); err == nil {
					ts = uint64(t.UnixMilli())
				} else {
					ts = uint64(time.Now().UnixMilli())
				}

				if !a.ship(&protocol.DataMessage{
					EventType:   agentsEventType,
					JsonPayload: agent,
					TimestampMs: ts,
				}) {
					return
				}
				if agentID != "" {
					shippedAgents[agentID] = updatedAt
				}
				nShipped++
			}

			cursor := resp.NextPageCursor()
			if cursor == "" {
				completedWalk = true
				break
			}
			qValues.Set("cursor", cursor)
		}

		if completedWalk {
			// The walk covered the whole inventory: what wasn't seen is gone.
			shippedAgents = seenAgents
		}

		a.conf.ClientOptions.DebugLog(fmt.Sprintf("agents inventory poll complete (seen=%d shipped=%d)", nFetched, nShipped))
	}
}

func getTimestampElement(event map[string]interface{}, path string) (string, bool) {
	if lca, ok := event[path].(string); ok {
		return lca, true
	}
	for _, v := range event {
		subEvent, ok := v.(map[string]interface{})
		if !ok {
			continue
		}
		if lca, ok := subEvent[path].(string); ok {
			return lca, true
		}
	}
	return "", false
}
