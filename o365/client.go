package usp_o365

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/refractionPOINT/gjson"
	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// defaultPollInterval is how long fetchEvents waits between polling cycles
// once all immediately-available pages have been consumed.
const defaultPollInterval = 5 * time.Minute

const (
	// httpTimeout bounds each request to the Management API.
	httpTimeout = 2 * time.Minute

	// defaultRetryBaseDelay and defaultRetryMaxDelay bound the exponential
	// backoff between retries of a request that failed transiently.
	defaultRetryBaseDelay = 1 * time.Second
	defaultRetryMaxDelay  = 5 * time.Minute

	// defaultMaxRetryAfter caps how long a server-provided Retry-After can
	// idle a collection loop.
	defaultMaxRetryAfter = 15 * time.Minute

	// defaultFailureEscalation is how long a collection loop may keep failing
	// with transient errors (throttling, 5xx, network), without downloading
	// any content, before the failure is reported with OnError instead of
	// OnWarning.
	defaultFailureEscalation = 30 * time.Minute

	// defaultContentRetryLimit is how long one content blob is retried within
	// a poll before the adapter moves on to the rest of the page. The blob
	// isn't recorded as done, so a later poll tries it again after any
	// outstanding Retry-After.
	defaultContentRetryLimit = 10 * time.Minute

	// Bound per-collector bookkeeping even if a listing contains many failures.
	maxLeftBlobs = 4096
)

// uspSink is the subset of *uspclient.Client the adapter depends on. Expressing
// it as an interface lets tests substitute an in-memory sink for the real
// LimaCharlie client; *uspclient.Client satisfies it unchanged.
type uspSink interface {
	ShipWithReceipt(message *protocol.DataMessage, timeout time.Duration) (uspclient.AdmissionReceipt, error)
	ObserveReceipt(uspclient.AdmissionReceipt) uspclient.ReceiptObservation
	Drain(timeout time.Duration) error
	Close() ([]*protocol.DataMessage, error)
}

// DedupeStats counts what deduplication did during one polling cycle of one
// content type.
type DedupeStats struct {
	// BlobsFetched is the number of content blobs downloaded and fully
	// handled.
	BlobsFetched int
	// BlobsSkipped is the number of listed blobs skipped as already done.
	BlobsSkipped int
	// EventsShipped counts SDK admissions, including an unconfirmed tail if
	// the poll aborts. Dedupe markers require separate ACK confirmation.
	EventsShipped int
	// EventsDuplicate is the number of events skipped because the deduper
	// had already recorded their Id (typically shipped from another blob).
	EventsDuplicate int
	// EventsRepeated is the number of events skipped because the same Id
	// appeared earlier in the same blob. Only reported with a
	// utils.BatchDeduper; other dedupers count these as EventsDuplicate.
	EventsRepeated int
}

type listItem struct {
	ContentType       string `json:"contentType,omitempty"`
	ContentID         string `json:"contentId,omitempty"`
	ContentURI        string `json:"contentUri,omitempty"`
	ContentCreated    string `json:"contentCreated,omitempty"`
	ContentExpiration string `json:"contentExpiration,omitempty"`
}

// Office 365 Management API endpoints for different cloud environments
// Reference: https://docs.microsoft.com/en-us/office/office-365-management-api/office-365-management-apis-overview#office-365-management-apis-overview
var URL = map[string]string{
	"enterprise":   "https://manage.office.com/api/v1.0/",
	"gcc-gov":      "https://manage-gcc.office.com/api/v1.0/",
	"gcc-high-gov": "https://manage.office365.us/api/v1.0/",
	"dod-gov":      "https://manage.protection.apps.mil/api/v1.0/",
}

// OAuth2 token endpoints for different cloud environments
// References:
// - Commercial/GCC: https://docs.microsoft.com/en-us/azure/active-directory/develop/authentication-national-clouds#azure-ad-authentication-endpoints
// - GCC High/DoD: https://docs.microsoft.com/en-us/azure/azure-government/compare-azure-government-global-azure#azure-active-directory-premium-p1-and-p2
// - Government clouds: https://docs.microsoft.com/en-us/graph/deployments#microsoft-graph-and-graph-explorer-service-root-endpoints
var TokenURL = map[string]string{
	"enterprise":   "https://login.windows.net/",
	"gcc-gov":      "https://login.windows.net/",
	"gcc-high-gov": "https://login.microsoftonline.us/",
	"dod-gov":      "https://login.microsoftonline.us/",
}

const (
	commercialResource = "https://manage.office.com"
	gccHost            = "manage-gcc.office.com"
	gccResource        = "https://" + gccHost
)

// Resource scopes for OAuth2 authentication, must match the target API environment
// Reference: https://learn.microsoft.com/en-us/office/office-365-management-api/troubleshooting-the-office-365-management-activity-api#get-an-access-token
var ResourceScope = map[string]string{
	"enterprise":   commercialResource,
	"gcc-gov":      gccResource,
	"gcc-high-gov": "https://manage.office365.us",
	"dod-gov":      "https://manage.protection.apps.mil",
}

type Office365Adapter struct {
	conf       Office365Config
	uspClient  uspSink
	httpClient *http.Client
	transport  *http.Transport

	endpoint     string
	endpointType string

	chStopped chan struct{}
	wgSenders sync.WaitGroup
	doStop    *utils.Event

	// stopCtx is cancelled by Close so that in-flight requests end at once.
	stopCtx    context.Context
	cancelStop context.CancelFunc

	// checker is conf.Deduper when it can check a key without recording it.
	// Content is recorded only after the peer confirms delivery.
	checker utils.CheckingDeduper

	// batcher is conf.Deduper when it can also check and record many keys per
	// call. It is then used in place of checker, one call per page of blobs and
	// per chunk of events instead of one per key.
	batcher utils.BatchDeduper

	ctx context.Context
}

type Office365Config struct {
	ClientOptions uspclient.ClientOptions `json:"client_options" yaml:"client_options"`
	Domain        string                  `json:"domain" yaml:"domain"`
	TenantID      string                  `json:"tenant_id" yaml:"tenant_id"`
	PublisherID   string                  `json:"publisher_id" yaml:"publisher_id"`
	ClientID      string                  `json:"client_id" yaml:"client_id"`
	ClientSecret  string                  `json:"client_secret" yaml:"client_secret"`
	Endpoint      string                  `json:"endpoint" yaml:"endpoint"`
	ContentTypes  string                  `json:"content_types" yaml:"content_types"`
	StartTime     string                  `json:"start_time" yaml:"start_time"`

	// TokenURL, when set, fully overrides the OAuth2 token endpoint URL. When
	// empty (the default), the token endpoint is derived from Endpoint /
	// Domain / TenantID as usual. It exists for tests and for private cloud
	// deployments fronting their own AAD endpoint.
	TokenURL string `json:"token_url" yaml:"token_url"`

	Deduper utils.Deduper `json:"-" yaml:"-"`

	// OnDedupeStats, when set, is called once per polling cycle of a content
	// type with what deduplication did during that cycle. It is called from
	// the collection goroutines, so it must be safe for concurrent use and
	// must not block.
	OnDedupeStats func(DedupeStats) `json:"-" yaml:"-"`

	// PollInterval is how long to wait between polling cycles. It is not
	// settable through a config file; it exists as a seam for tests. Defaults
	// to 5 minutes.
	PollInterval time.Duration `json:"-" yaml:"-"`

	// Retry timing; zero means the default. Tests shorten them.
	retryBaseDelay      time.Duration
	retryMaxDelay       time.Duration
	maxRetryAfter       time.Duration
	failureEscalation   time.Duration
	contentRetryLimit   time.Duration
	confirmationTimeout time.Duration
}

func (c *Office365Config) Validate() error {
	if err := c.ClientOptions.Validate(); err != nil {
		return fmt.Errorf("client_options: %v", err)
	}
	if c.Domain == "" {
		return errors.New("missing domain")
	}
	if c.TenantID == "" {
		return errors.New("missing tenant_id")
	}
	if c.PublisherID == "" {
		return errors.New("missing publisher_id")
	}
	if c.ClientID == "" {
		return errors.New("missing client_id")
	}
	if c.ClientSecret == "" {
		return errors.New("missing client_secret")
	}
	if c.Endpoint == "" {
		return errors.New("missing endpoint")
	}
	_, ok := URL[c.Endpoint]
	if !isURLEndpoint(c.Endpoint) && !ok {
		return fmt.Errorf("invalid endpoint, not https or in %v", URL)
	}
	return nil
}

// isURLEndpoint reports whether the configured endpoint is an explicit URL
// rather than one of the named environments. http is accepted (in addition to
// https) so local mocks/tests can stand in for the Management API.
func isURLEndpoint(endpoint string) bool {
	return strings.HasPrefix(endpoint, "https://") || strings.HasPrefix(endpoint, "http://")
}

func NewOffice365Adapter(ctx context.Context, conf Office365Config) (*Office365Adapter, chan struct{}, error) {
	return newOffice365Adapter(ctx, conf, nil)
}

// newOffice365Adapter is the implementation behind NewOffice365Adapter. When
// sink is non-nil it is used in place of a real LimaCharlie client -- the seam
// tests use to capture shipped events.
func newOffice365Adapter(ctx context.Context, conf Office365Config, sink uspSink) (*Office365Adapter, chan struct{}, error) {
	// Validate receipt and deduper compatibility before creating any clients,
	// local dedupers, transports or collection goroutines.
	if sink == nil && conf.ClientOptions.TestSinkMode {
		return nil, nil, errors.New("office365: TestSinkMode is unsupported because delivery confirmation requires USP receipts")
	}
	if conf.Deduper != nil {
		if _, ok := conf.Deduper.(utils.CheckingDeduper); !ok {
			return nil, nil, errors.New("office365: Deduper must implement utils.CheckingDeduper (utils.BatchDeduper is also supported)")
		}
	}
	var err error

	if conf.PollInterval <= 0 {
		conf.PollInterval = defaultPollInterval
	}
	if conf.retryBaseDelay <= 0 {
		conf.retryBaseDelay = defaultRetryBaseDelay
	}
	if conf.retryMaxDelay <= 0 {
		conf.retryMaxDelay = defaultRetryMaxDelay
	}
	if conf.maxRetryAfter <= 0 {
		conf.maxRetryAfter = defaultMaxRetryAfter
	}
	if conf.failureEscalation <= 0 {
		conf.failureEscalation = defaultFailureEscalation
	}
	if conf.contentRetryLimit <= 0 {
		conf.contentRetryLimit = defaultContentRetryLimit
	}

	// If no deduper is provided, use a local one.
	if conf.Deduper == nil {
		conf.Deduper, err = utils.NewLocalDeduper(1*time.Hour, 24*time.Hour)
		if err != nil {
			return nil, nil, err
		}
	}

	a := &Office365Adapter{
		conf:   conf,
		ctx:    context.Background(),
		doStop: utils.NewEvent(),
	}
	a.stopCtx, a.cancelStop = context.WithCancel(context.Background())
	if bd, ok := conf.Deduper.(utils.BatchDeduper); ok {
		a.batcher = bd
		a.checker = bd
	} else if cd, ok := conf.Deduper.(utils.CheckingDeduper); ok {
		a.checker = cd
	}

	if isURLEndpoint(conf.Endpoint) {
		a.endpoint = conf.Endpoint
		a.endpointType = "custom"
	} else if v, ok := URL[conf.Endpoint]; ok {
		a.endpoint = v
		a.endpointType = conf.Endpoint
	} else {
		return nil, nil, fmt.Errorf("not a valid api endpoint: %s", conf.Endpoint)
	}

	if sink != nil {
		a.uspClient = sink
	} else {
		a.uspClient, err = uspclient.NewClient(ctx, conf.ClientOptions)
		if err != nil {
			return nil, nil, err
		}
	}

	// Retain proxy settings, idle expiry and TLS defaults. Shorten the dial
	// timeout to ten seconds while keeping context cancellation.
	a.transport = http.DefaultTransport.(*http.Transport).Clone()
	a.transport.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	a.httpClient = &http.Client{Timeout: httpTimeout, Transport: a.transport}

	a.chStopped = make(chan struct{})

	if err := a.updateBearerToken(); err != nil {
		return nil, nil, err
	}

	// Set sane default for the content types.
	if a.conf.ContentTypes == "" {
		a.conf.ContentTypes = "Audit.AzureActiveDirectory,Audit.Exchange,Audit.SharePoint,Audit.General,DLP.All"
	}

	nCollecting := 0
	for _, ct := range strings.Split(a.conf.ContentTypes, ",") {
		ct = strings.TrimSpace(ct)
		if ct == "" {
			continue
		}
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("starting to fetch %s events", ct))

		url := fmt.Sprintf("%s%s/activity/feed/subscriptions/start?contentType=%s&PublisherIdentifier=%s", a.endpoint, a.conf.TenantID, ct, a.conf.PublisherID)
		sub, err := a.makeOneRegistrationRequest(url)
		if err != nil {
			a.conf.ClientOptions.OnError(fmt.Errorf("failed to register subscription to %s: %v", url, err))
			a.Close()
			return nil, nil, fmt.Errorf("failed to register subscription to %s: %v", url, err)
		}
		if len(sub) != 0 {
			a.conf.ClientOptions.DebugLog(fmt.Sprintf("subscription created: %+v", sub))
		}

		nCollecting++

		a.wgSenders.Add(1)
		url = fmt.Sprintf("%s%s/activity/feed/subscriptions/content?contentType=%s&PublisherIdentifier=%s", a.endpoint, a.conf.TenantID, ct, a.conf.PublisherID)
		go a.fetchEvents(url)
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

func (a *Office365Adapter) Close() error {
	defer utils.StopBlockedProducers(a.uspClient)()
	a.conf.ClientOptions.DebugLog("closing")
	a.doStop.Set()
	a.cancelStop()
	a.wgSenders.Wait()
	err1 := a.uspClient.Drain(1 * time.Minute)
	_, err2 := utils.CloseUSP(a.uspClient, a.conf.ClientOptions)
	// oauth2.Transport doesn't forward CloseIdleConnections to its base.
	a.transport.CloseIdleConnections()

	a.conf.Deduper.Close()

	if err1 != nil {
		return err1
	}

	return err2
}

func (a *Office365Adapter) fetchEvents(url string) {
	defer a.wgSenders.Done()
	defer a.conf.ClientOptions.DebugLog("fetching of events exiting")

	fs := &failureState{}
	isFirstRun := true
	for isFirstRun || !a.doStop.WaitFor(a.conf.PollInterval) {
		now := time.Now().UTC()
		start := a.conf.StartTime
		if !isFirstRun || start == "" {
			start = now.Add(-3 * time.Hour).Format("2006-01-02T15:04:05")
		}
		end := now.Format("2006-01-02T15:04:05")
		isFirstRun = false

		if a.pollOnce(fmt.Sprintf("%s&startTime=%s&endTime=%s", url, start, end), fs) {
			fs.reset()
		}
	}
}

// pollOnce lists every page of the window and ships the content of every blob
// not already done. It returns false when transient failures remain, so only
// those failures keep the continuous-outage clock running across polls.
func (a *Office365Adapter) pollOnce(pageURL string, fs *failureState) bool {
	a.expireLeftBlobs(fs, time.Now())
	stats := &DedupeStats{}
	if a.conf.OnDedupeStats != nil {
		defer func() { a.conf.OnDedupeStats(*stats) }()
	}
	complete := true
	for pageURL != "" {
		body, header, err := a.getWithRetry(pageURL, "list api", fs, 0)
		if err != nil {
			if err != errStopped {
				a.conf.ClientOptions.OnError(fmt.Errorf("office365 list api: %v", err))
			}
			return false
		}

		items := []listItem{}
		if err := json.Unmarshal(body, &items); err != nil {
			a.conf.ClientOptions.OnError(fmt.Errorf("office365 list api invalid json: %v", err))
			return false
		}
		pageURL = header.Get("NextPageUri")

		a.conf.ClientOptions.DebugLog(fmt.Sprintf("listed %d events (with page: %v)", len(items), pageURL != ""))

		pageComplete, abort := a.processPage(items, fs, stats)
		if abort {
			return false
		}
		complete = complete && pageComplete
	}
	return complete
}

// processItems downloads and ships the content blobs of one listing page. With
// a CheckingDeduper, a blob is recorded as done only once all of its events
// were confirmed, so a blob interrupted by an error or by Close is fetched again
// by the next poll, or by the next instance sharing the deduper. complete is
// false when transient retries were exhausted; abort is true when the poll
// must stop. Other unprocessed blobs have a separate failure clock.
func (a *Office365Adapter) processItems(items []listItem, fs *failureState) (complete bool, abort bool) {
	return a.processPage(items, fs, &DedupeStats{})
}

// processPage is processItems accumulating what deduplication did into stats.
// With a BatchDeduper, whether the page's blobs are done is checked in one call
// before the page is worked through, so a blob that another instance sharing the
// deduper finishes meanwhile is downloaded again. Its events with an Id are
// still skipped at event level; events without an Id ship twice.
func (a *Office365Adapter) processPage(items []listItem, fs *failureState, stats *DedupeStats) (complete bool, abort bool) {
	nFetched := 0
	nShipped := 0
	nSkipped := 0
	nLeft := 0
	transientLeft := false
	defer func() {
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("fetched %d, shipped %d: skipped: %d left unprocessed: %d", nFetched, nShipped, nSkipped, nLeft))
	}()

	var blobDone []bool
	if a.batcher != nil && len(items) != 0 {
		keys := make([]utils.DedupeKey, len(items))
		for i, item := range items {
			keys[i] = blobKey(item)
		}
		blobDone = a.batcher.CheckMany(keys)
	}

	for i, item := range items {
		if a.doStop.IsSet() {
			return false, true
		}
		var done bool
		if a.batcher != nil {
			// A short answer means the backend failed open for the rest.
			done = i < len(blobDone) && blobDone[i]
		} else {
			done = a.isDone(item.ContentID)
		}
		if done {
			delete(fs.leftBlobs, item.ContentID)
			nSkipped++
			stats.BlobsSkipped++
			continue
		}

		left, tracked := fs.leftBlobs[item.ContentID]
		if time.Now().Before(left.notBefore) || (!tracked && time.Now().Before(fs.untrackedNotBefore)) {
			// Keep the vendor's retry time across polls without blocking
			// other blobs on this page or recording this one as done.
			transientLeft = true
			nLeft++
			continue
		}

		content, _, err := a.getWithRetry(item.ContentURI, "content api", fs, a.conf.contentRetryLimit)
		if err != nil {
			if err == errStopped {
				return false, true
			}
			var ae *apiError
			if errors.As(err, &ae) && (ae.gone || ae.transient) {
				if ae.transient {
					transientLeft = true
				} else {
					delete(fs.leftBlobs, item.ContentID)
				}
				a.leaveBlob(item, fs, ae.transient, err)
				nLeft++
				continue
			}
			a.conf.ClientOptions.OnError(fmt.Errorf("office365 content api: %v", err))
			return false, true
		}
		if !gjson.ValidBytes(content) {
			a.leaveBlob(item, fs, true, errors.New("content api returned invalid json"))
			nLeft++
			continue
		}
		// Content is flowing again: the failure clock restarts.
		fs.reset()

		var shipped, skipped int
		var ok bool
		if a.batcher != nil {
			var c eventCounts
			c, ok = a.shipContentBatch(content)
			shipped, skipped = c.shipped, c.duplicate+c.repeated
			stats.EventsShipped += c.shipped
			stats.EventsDuplicate += c.duplicate
			stats.EventsRepeated += c.repeated
		} else {
			shipped, skipped, ok = a.shipContent(content)
			stats.EventsShipped += shipped
			stats.EventsDuplicate += skipped
		}
		nShipped += shipped
		nSkipped += skipped
		if !ok {
			return false, true
		}
		if a.batcher != nil {
			a.batcher.AddMany([]utils.DedupeKey{blobKey(item)})
		} else {
			a.markDone(item.ContentID)
		}
		delete(fs.leftBlobs, item.ContentID)
		nFetched++
		stats.BlobsFetched++
	}
	return !transientLeft, false
}

// leaveBlob reports a blob left unprocessed. Invalid JSON and exhausted
// transient retries also get an independent clock: other successful blobs
// must not hide one that keeps failing until it ages out of the listing.
func (a *Office365Adapter) leaveBlob(item listItem, fs *failureState, track bool, err error) {
	a.conf.ClientOptions.OnWarning(fmt.Sprintf("office365 content api, leaving blob for the next poll: %v", err))
	if !track {
		return
	}
	now := time.Now()
	left, exists := fs.leftBlobs[item.ContentID]
	if !exists {
		if len(fs.leftBlobs) >= maxLeftBlobs {
			a.reportLeftBlobs(fs, now, "too many unprocessed content blobs to track; some content may age out before recovery")
			var ae *apiError
			if errors.As(err, &ae) && ae.notBefore.After(fs.untrackedNotBefore) {
				// No room for another key: conservatively defer untracked
				// blobs rather than forget a vendor's retry time.
				fs.untrackedNotBefore = ae.notBefore
			}
			return
		}
		if fs.leftBlobs == nil {
			fs.leftBlobs = make(map[string]leftBlob)
		}
		left = leftBlob{since: now, expires: now.Add(3 * time.Hour)}
		// Once outside the rolling listing window or vendor retention, the
		// entry can't be retried here. Missing dates use the bounded fallback.
		if created, err := time.Parse(time.RFC3339, item.ContentCreated); err == nil {
			left.expires = created.Add(3 * time.Hour)
		}
		if expiry, err := time.Parse(time.RFC3339, item.ContentExpiration); err == nil && expiry.Before(left.expires) {
			left.expires = expiry
		}
	}
	var ae *apiError
	if errors.As(err, &ae) && ae.notBefore.After(left.notBefore) {
		left.notBefore = ae.notBefore
	}
	fs.leftBlobs[item.ContentID] = left
	if now.Sub(left.since) >= a.conf.failureEscalation {
		a.reportLeftBlobs(fs, now, "content blob remains unprocessed despite repeated polls")
	}
}

func (a *Office365Adapter) expireLeftBlobs(fs *failureState, now time.Time) {
	for key, left := range fs.leftBlobs {
		if !now.Before(left.expires) {
			// A blob first seen near the end of its window can expire before
			// the escalation period. Don't silently forget that lost retry.
			a.reportLeftBlobs(fs, now, "unprocessed content blob left the listing window or expired before recovery")
			// Retain a pending retry time even if the vendor still lists
			// this expired blob. Capacity remains bounded by maxLeftBlobs.
			if !now.Before(left.notBefore) {
				delete(fs.leftBlobs, key)
			}
			continue
		}
		if now.Sub(left.since) >= a.conf.failureEscalation {
			a.reportLeftBlobs(fs, now, "content blob remains unprocessed despite repeated polls")
		}
	}
}

func (a *Office365Adapter) reportLeftBlobs(fs *failureState, now time.Time, message string) {
	// Aggregate overdue/capacity reports once per period, rather than one
	// OnError per blob or poll when an on-prem host keeps running.
	if !fs.lastBlobError.IsZero() && now.Sub(fs.lastBlobError) < a.conf.failureEscalation {
		return
	}
	fs.lastBlobError = now
	// Advisory: the adapter keeps running and retrying the blobs it tracks.
	// A host that restarted it in response would lose that tracking.
	a.conf.ClientOptions.OnError(utils.PersistentVendorFailure(fmt.Errorf("office365 content api: %s", message)))
}

// shipContent ships every event of a content blob. There is apparently no
// standard deduplication key in these logs and MS makes no guarantees of
// uniqueness, so we take a best stab by using the ID per event, recorded only
// once the peer confirms it. It returns false if admission or confirmation fails.
func (a *Office365Adapter) shipContent(content []byte) (int, int, bool) {
	counts, ok := a.shipContentBatch(content)
	return counts.shipped, counts.duplicate + counts.repeated, ok
}

// blobKey is the dedupe key of a listed content blob, timed by the blob's
// contentCreated (zero if missing or unparseable).
func blobKey(item listItem) utils.DedupeKey {
	return utils.DedupeKey{Key: confirmedKey(item.ContentID), Time: parseSourceTime(item.ContentCreated)}
}

// parseSourceTime parses a time reported by the Management API: RFC 3339 with
// a zone (contentCreated, like 2026-10-28T12:34:56.000Z) or without one
// (CreationTime, like 2026-10-28T12:34:56, which is UTC), with or without
// fractional seconds. It returns the zero time if v is empty or unparseable.
func parseSourceTime(v string) time.Time {
	v = strings.TrimSpace(v)
	if v == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05"} {
		if t, err := time.Parse(layout, v); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

// dedupeBatchSize bounds the number of keys sent to a BatchDeduper in one call.
const dedupeBatchSize = 1000

// eventCounts is what shipContentBatch did with the events of one blob.
type eventCounts struct {
	shipped   int
	duplicate int // already recorded by the deduper
	repeated  int // same Id earlier in the same blob
}

// batchEvent is one event of a blob while it is being deduplicated.
type batchEvent struct {
	raw string
	key utils.DedupeKey // empty Key: no Id, always shipped, never recorded
	// checkIdx is the index of the event's key in the chunk's CheckMany call,
	// -1 if the event isn't checked (no Id, or repeated in the blob).
	checkIdx int
	repeated bool
}

// shipContentBatch checks and confirms the events of a blob in bounded chunks.
// A BatchDeduper checks and records keys in one call per chunk; a CheckingDeduper
// uses individual key operations around the same chunk confirmation barrier.
// Events confirmed before a failure are still recorded,
// so a retry of the blob doesn't ship them again. Repeats of an Id inside the
// blob are skipped here, since the deduper can't see them before they are
// recorded. It returns false if admission or confirmation fails.
func (a *Office365Adapter) shipContentBatch(content []byte) (eventCounts, bool) {
	var counts eventCounts
	seen := map[string]struct{}{}
	chunk := make([]batchEvent, 0, dedupeBatchSize)

	flush := func() bool {
		ok := a.shipChunk(chunk, seen, &counts)
		chunk = chunk[:0]
		return ok
	}

	ok := true
	gjson.ParseBytes(content).ForEach(func(_, event gjson.Result) bool {
		chunk = append(chunk, batchEvent{raw: event.Raw, key: utils.DedupeKey{
			Key:  confirmedKey(event.Get("Id").String()),
			Time: parseSourceTime(event.Get("CreationTime").String()),
		}})
		if len(chunk) < dedupeBatchSize {
			return true
		}
		ok = flush()
		return ok
	})
	if ok && len(chunk) != 0 {
		ok = flush()
	}
	return counts, ok
}

// shipChunk deduplicates, ships and records one chunk of a blob's events. seen
// holds the Ids of the blob's earlier chunks and is extended with this one's.
// Markers are written after the chunk's confirmation barrier, using a batch
// call when supported. A crash before those writes or an overlapping instance
// can replay confirmed events. That costs duplicates, never undelivered data.
func (a *Office365Adapter) shipChunk(chunk []batchEvent, seen map[string]struct{}, counts *eventCounts) (complete bool) {
	if a.doStop.IsSet() {
		return false
	}

	var toCheck []utils.DedupeKey
	for i := range chunk {
		e := &chunk[i]
		e.checkIdx = -1
		if e.key.Key == "" {
			continue
		}
		if _, ok := seen[e.key.Key]; ok {
			e.repeated = true
			continue
		}
		seen[e.key.Key] = struct{}{}
		e.checkIdx = len(toCheck)
		toCheck = append(toCheck, e.key)
	}
	var known []bool
	if len(toCheck) != 0 {
		if a.batcher != nil {
			known = a.batcher.CheckMany(toCheck)
		} else if a.checker != nil {
			known = make([]bool, len(toCheck))
			for i, key := range toCheck {
				known[i] = a.checker.Check(key.Key)
			}
		}
	}

	type pendingEvent struct {
		key     utils.DedupeKey
		receipt uspclient.AdmissionReceipt
	}
	ctx, cancel := context.WithTimeout(a.stopCtx, a.confirmationTimeout())
	defer cancel()
	defer a.reportConfirmationTimeout(ctx)
	var pending []pendingEvent
	// Keep at most one chunk of receipts, including ID-less records. A partial
	// failure can commit confirmed events, but never the whole blob.
	defer func() {
		var confirmed []utils.DedupeKey
		for _, p := range pending {
			if !a.waitConfirmedContext(ctx, p.receipt) {
				complete = false
				continue
			}
			if p.key.Key != "" {
				confirmed = append(confirmed, p.key)
			}
		}
		if len(confirmed) != 0 {
			if a.batcher != nil {
				a.batcher.AddMany(confirmed)
			} else if a.checker != nil {
				for _, key := range confirmed {
					a.checker.CheckAndAdd(key.Key)
				}
			}
		}
	}()

	// Request a prompt cumulative ACK at the chunk barrier. Trailing known
	// duplicates and repeats are skipped, so the last array item may not ship.
	lastToSend := -1
	for i, e := range chunk {
		knownDuplicate := e.checkIdx >= 0 && e.checkIdx < len(known) && known[e.checkIdx]
		if !e.repeated && !knownDuplicate {
			lastToSend = i
		}
	}
	for i, e := range chunk {
		if e.repeated {
			counts.repeated++
			continue
		}
		// A short answer means the backend failed open for the rest.
		if e.checkIdx >= 0 && e.checkIdx < len(known) && known[e.checkIdx] {
			counts.duplicate++
			continue
		}
		receipt, ok := a.admitContext(ctx, e.raw, i == lastToSend)
		if !ok {
			// Fatal admission must not wait for an ACK request that never shipped.
			// The deferred observer can still commit an already confirmed prefix.
			cancel()
			return false
		}
		pending = append(pending, pendingEvent{key: e.key, receipt: receipt})
		counts.shipped++
	}
	return true
}

func (a *Office365Adapter) reportConfirmationTimeout(ctx context.Context) {
	if ctx.Err() == context.DeadlineExceeded {
		a.conf.ClientOptions.OnWarning("office365 admission or delivery confirmation timed out; leaving content eligible for replay")
	}
}

func (a *Office365Adapter) confirmationTimeout() time.Duration {
	if a.conf.confirmationTimeout > 0 {
		return a.conf.confirmationTimeout
	}
	return 10 * time.Minute
}

func (a *Office365Adapter) admitContext(ctx context.Context, raw string, ackRequested bool) (uspclient.AdmissionReceipt, bool) {
	msg := &protocol.DataMessage{
		TextPayload:  raw,
		AckRequested: ackRequested,
		TimestampMs:  uint64(time.Now().UnixNano() / int64(time.Millisecond)),
	}
	var receipt uspclient.AdmissionReceipt
	var err error
	warned := false
	for {
		if ctx.Err() != nil {
			return receipt, false
		}
		receipt, err = a.uspClient.ShipWithReceipt(msg, 100*time.Millisecond)
		if err != uspclient.ErrorBufferFull {
			break
		}
		if !warned {
			a.conf.ClientOptions.OnWarning("stream falling behind")
			warned = true
		}
	}
	if err != nil {
		if err != uspclient.ErrorClosed {
			a.conf.ClientOptions.OnError(fmt.Errorf("Ship(): %v", err))
		}
		a.doStop.Set()
		return receipt, false
	}
	return receipt, true
}

// confirmedKey separates ACK-confirmed markers from older admission markers.
// Older markers are ignored; source timestamps and backend TTLs are unchanged.
// Empty event IDs must remain empty, so they never become dedupe keys.
func confirmedKey(key string) string {
	if key == "" {
		return ""
	}
	return "o365:ack:v1:" + key
}

// waitConfirmed observes a receipt and stops promptly on
// shutdown. A stalled ACK ends this attempt after a bounded interval, leaving
// its event and blob eligible for replay. An SDK close is never confirmation.
func (a *Office365Adapter) waitConfirmedContext(ctx context.Context, receipt uspclient.AdmissionReceipt) bool {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		obs := a.uspClient.ObserveReceipt(receipt)
		if obs.Lifetime != uspclient.ReceiptLive {
			return false
		}
		if obs.Frame == uspclient.ReceiptAcknowledged {
			return true
		}
		if obs.Frame != uspclient.ReceiptRetained {
			return false
		}
		select {
		case <-ctx.Done():
			// An ACK may race cancellation while the observer is asleep.
			obs = a.uspClient.ObserveReceipt(receipt)
			return obs.Frame == uspclient.ReceiptAcknowledged && obs.Lifetime == uspclient.ReceiptLive
		case <-tick.C:
		}
	}
}

// isDone checks a blob's confirmed marker without writing anything. Older
// admission markers are ignored. The constructor requires a CheckingDeduper.
func (a *Office365Adapter) isDone(key string) bool {
	if a.checker != nil {
		return a.checker.Check(confirmedKey(key))
	}
	// Defensive fallback for an incompletely initialized adapter.
	return false
}

// markDone records a blob after all required events have been confirmed by
// peer ACKs observed while the SDK client was live.
func (a *Office365Adapter) markDone(key string) {
	if a.checker != nil {
		// Overlapping instances can duplicate work between Check and this
		// commit. Preserving unshipped data takes priority over that race.
		a.checker.CheckAndAdd(confirmedKey(key))
	}
}

func (a *Office365Adapter) updateBearerToken() error {
	// Determine the correct OAuth2 token URL and resource scope based on the endpoint type
	// This is critical for government clouds to avoid "Confidential Client is not supported in Cross Cloud request" errors
	// Reference: https://docs.microsoft.com/en-us/azure/azure-government/compare-azure-government-global-azure#guidance-for-developers
	var tokenURL, resourceScope string

	if a.endpointType == "custom" {
		// For custom endpoints, default to enterprise settings
		tokenURL = fmt.Sprintf("https://login.windows.net/%s/oauth2/token?api-version=1.0", a.conf.Domain)
		resourceScope = commercialResource
	} else if baseTokenURL, ok := TokenURL[a.endpointType]; ok {
		// Use the correct OAuth2 endpoint for the cloud environment
		if a.endpointType == "gcc-high-gov" || a.endpointType == "dod-gov" {
			// For GCC High and DoD, use tenant ID and v2.0 endpoint
			tokenURL = fmt.Sprintf("%s%s/oauth2/v2.0/token", baseTokenURL, a.conf.TenantID)
		} else {
			// For enterprise and GCC, use domain and v1.0 endpoint
			tokenURL = fmt.Sprintf("%s%s/oauth2/token?api-version=1.0", baseTokenURL, a.conf.Domain)
		}
		resourceScope = ResourceScope[a.endpointType]
	} else {
		// Fallback to enterprise settings
		tokenURL = fmt.Sprintf("https://login.windows.net/%s/oauth2/token?api-version=1.0", a.conf.Domain)
		resourceScope = commercialResource
	}

	// An explicit token_url overrides whatever was derived above.
	if a.conf.TokenURL != "" {
		tokenURL = a.conf.TokenURL
	}

	var conf *clientcredentials.Config

	// GCC High and DoD use v2.0 endpoints which require 'scope' parameter instead of 'resource'
	if a.endpointType == "gcc-high-gov" || a.endpointType == "dod-gov" {
		conf = &clientcredentials.Config{
			ClientID:     a.conf.ClientID,
			ClientSecret: a.conf.ClientSecret,
			TokenURL:     tokenURL,
			Scopes:       []string{resourceScope + "/.default"},
		}
	} else {
		// Enterprise and regular GCC use v1.0 endpoints with 'resource' parameter
		conf = &clientcredentials.Config{
			ClientID:     a.conf.ClientID,
			ClientSecret: a.conf.ClientSecret,
			TokenURL:     tokenURL,
			EndpointParams: url.Values{
				"resource": []string{resourceScope},
			},
		}
	}

	// OAuth2's default transport refreshes tokens with a fixed context, so
	// a content deadline would not interrupt a refresh. Share cached tokens,
	// but refresh with the current request's context (including Close).
	transport := &tokenTransport{
		conf: conf, client: a.httpClient, lock: make(chan struct{}, 1),
		endpoint:  tokenEndpointTransport{base: a.httpClient.Transport, maxRetryAfter: a.conf.maxRetryAfter},
		onWarning: a.conf.ClientOptions.OnWarning,
	}
	if a.endpointType == "gcc-gov" && resourceScope == gccResource {
		transport.gccAudience.Store(gccAudienceUnproven)
	}
	a.httpClient = &http.Client{Timeout: httpTimeout, Transport: transport}

	return nil
}

// tokenTransport serializes refreshes while allowing requests waiting for a
// token to stop at their own deadline. The token endpoint uses the same base
// client as API requests, preserving its proxy, timeout and TLS settings.
type tokenTransport struct {
	conf        *clientcredentials.Config
	client      *http.Client
	lock        chan struct{}
	token       *oauth2.Token
	endpoint    tokenEndpointTransport // accessed only while lock is held
	gccAudience atomic.Uint32          // first feed success and fallback compete to set this
	onWarning   func(string)
}

const (
	gccAudienceUnused uint32 = iota
	gccAudienceUnproven
	gccAudienceAccepted
	gccAudienceCommercial
)

func (t *tokenTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	token, testAudience, err := t.tokenFor(req.Context(), nil)
	if err != nil {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}
	send := func(req *http.Request, token *oauth2.Token) (*http.Response, error) {
		return (&oauth2.Transport{Base: t.client.Transport, Source: oauth2.StaticTokenSource(token)}).RoundTrip(req)
	}
	resp, err := send(req, token)
	if err != nil || !testAudience || req.URL.Scheme != "https" || !strings.EqualFold(req.URL.Host, gccHost) {
		return resp, err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		t.gccAudience.CompareAndSwap(gccAudienceUnproven, gccAudienceAccepted)
		return resp, nil
	}
	if (resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden) ||
		(req.Body != nil && req.Body != http.NoBody && req.GetBody == nil) {
		return resp, nil
	}

	// Before the first successful GCC request, the feed may reject the GCC
	// token without saying why. Replay once with the commercial audience.
	token, _, err = t.tokenFor(req.Context(), resp)
	if err != nil {
		return nil, err
	}
	if token == nil {
		return resp, nil // Another request established that the GCC token works.
	}
	retry := req.Clone(req.Context())
	if req.GetBody != nil {
		retry.Body, err = req.GetBody()
		if err != nil {
			return nil, err
		}
	}
	return send(retry, token)
}

func (t *tokenTransport) tokenFor(ctx context.Context, rejected *http.Response) (*oauth2.Token, bool, error) {
	select {
	case t.lock <- struct{}{}:
	case <-ctx.Done():
		if rejected != nil {
			rejected.Body.Close()
		}
		return nil, false, ctx.Err()
	}
	switched := false
	defer func() {
		<-t.lock
		if switched && t.onWarning != nil {
			t.onWarning("office365 GCC authentication failed before the first successful feed request; retrying with the commercial audience")
		}
	}()
	if err := ctx.Err(); err != nil {
		if rejected != nil {
			rejected.Body.Close()
		}
		return nil, false, err
	}
	if rejected != nil {
		switched = t.tryCommercialResource()
		if !switched && t.gccAudience.Load() != gccAudienceCommercial {
			return nil, false, nil
		}
		rejected.Body.Close()
	}
	if t.token.Valid() {
		return t.token, t.gccAudience.Load() == gccAudienceUnproven, nil
	}

	tokenClient := *t.client
	tokenClient.Transport = &t.endpoint
	ctx = context.WithValue(ctx, oauth2.HTTPClient, &tokenClient)
	token, err := t.conf.Token(ctx)
	var rejection *oauth2.RetrieveError
	if ctx.Err() == nil && errors.As(err, &rejection) && isCredentialError(rejection) &&
		rejection.ErrorCode == "invalid_resource" && t.tryCommercialResource() {
		switched = true
		token, err = t.conf.Token(ctx)
	}
	if err == nil {
		t.token = token
		return token, t.gccAudience.Load() == gccAudienceUnproven, nil
	}

	transient := !isCredentialError(err)
	// OAuth2 loses the response on a body read failure or when a cancelled
	// auth-style probe replaces the first error. Use the last HTTP status.
	if resp := t.endpoint.lastFailure; resp != nil {
		transient = !isCredentialStatus(resp.StatusCode)
		err = fmt.Errorf("token endpoint %s: %w", resp.Status, err)
	}
	return nil, false, &apiError{err: err, transient: transient,
		retryAfter: max(0, time.Until(t.endpoint.notBefore))}
}

// tryCommercialResource is called with the token lock held. Once a GCC
// request has succeeded, the audience is fixed for this adapter instance.
func (t *tokenTransport) tryCommercialResource() bool {
	if !t.gccAudience.CompareAndSwap(gccAudienceUnproven, gccAudienceCommercial) {
		return false
	}
	t.conf.EndpointParams.Set("resource", commercialResource)
	t.token = nil
	return true
}

// tokenEndpointTransport enforces one bounded cooldown across collectors and
// OAuth2's internal auth-style probes. Capture headers before OAuth2 reads the
// body: a stalled body must not lose the cooldown or the failure's status.
// The enclosing tokenTransport lock serializes all access to this state.
type tokenEndpointTransport struct {
	base          http.RoundTripper
	maxRetryAfter time.Duration
	notBefore     time.Time
	lastFailure   *http.Response // status only; never retain a response body
}

func (t *tokenEndpointTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	err := req.Context().Err()
	if err == nil {
		if wait := time.Until(t.notBefore); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-req.Context().Done():
			}
			timer.Stop()
		}
		err = req.Context().Err()
	}
	if err != nil {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}

	t.notBefore = time.Time{}
	t.lastFailure = nil
	resp, err := t.base.RoundTrip(req)
	if resp != nil && resp.StatusCode >= 400 {
		t.lastFailure = &http.Response{Status: resp.Status, StatusCode: resp.StatusCode}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			if delay := min(parseRetryAfter(resp.Header.Get("Retry-After")), t.maxRetryAfter); delay > 0 {
				t.notBefore = time.Now().Add(delay)
			}
		}
	}
	return resp, err
}

func (a *Office365Adapter) makeOneRegistrationRequest(url string) (utils.Dict, error) {
	// Prepare the request.
	req, err := http.NewRequestWithContext(a.stopCtx, "POST", url, &bytes.Buffer{})
	if err != nil {
		a.doStop.Set()
		a.conf.ClientOptions.OnError(fmt.Errorf("http.NewRequest(): %v", err))
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	// Issue the request.
	resp, err := a.httpClient.Do(req)
	if err != nil {
		a.conf.ClientOptions.OnError(fmt.Errorf("http.Client.Do(): %v", err))
		return nil, err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode == http.StatusBadRequest && strings.Contains(string(body), "already enabled") {
		return nil, nil
	}

	// Evaluate if success.
	if resp.StatusCode != http.StatusOK {
		a.conf.ClientOptions.OnError(fmt.Errorf("office365 start api non-200: %s\nREQUEST: %s\nRESPONSE: %s", resp.Status, url, string(body)))
		return nil, errors.New(resp.Status)
	}

	// Parse the response.
	respData := utils.Dict{}
	if err := json.Unmarshal(body, &respData); err != nil {
		a.conf.ClientOptions.OnError(fmt.Errorf("office365 start api invalid json: %v (%s)", err, string(body)))
		return nil, fmt.Errorf("office365 start api invalid json: %v (%s)", err, string(body))
	}

	return respData, nil
}

// errStopped is returned by requests interrupted because the adapter is
// stopping.
var errStopped = errors.New("adapter stopping")

// apiError is a failed Management API request.
type apiError struct {
	err error
	// transient is set for throttling (429), server errors (5xx) and network
	// errors: retrying the same request can succeed.
	transient bool
	// retryAfter is the delay the server asked for, 0 if none.
	retryAfter time.Duration
	// notBefore preserves the selected retry time when a content budget ends.
	notBefore time.Time
	// gone is set when the content doesn't exist or has expired.
	gone bool
}

func (e *apiError) Error() string { return e.err.Error() }

// failureState tracks how long a collection loop has been failing. It is
// cleared when a content blob is downloaded or a whole poll completes, not by
// a successful listing alone, so a content outage still escalates.
type failureState struct {
	since              time.Time
	leftBlobs          map[string]leftBlob
	lastBlobError      time.Time
	untrackedNotBefore time.Time // bounded fallback when leftBlobs is full
}

type leftBlob struct {
	since     time.Time
	expires   time.Time
	notBefore time.Time
}

// failingFor marks the loop as failing and returns for how long it has been.
func (f *failureState) failingFor(now time.Time) time.Duration {
	if f.since.IsZero() {
		f.since = now
	}
	return now.Sub(f.since)
}

func (f *failureState) restart(now time.Time) { f.since = now }

func (f *failureState) reset() { f.since = time.Time{} }

// getWithRetry issues a GET until it succeeds, fails with a non-transient
// error, the adapter stops (errStopped), or, when giveUpAfter isn't 0, it has
// spent giveUpAfter on requests and waits (the last error is returned). Transient
// failures are retried with exponential backoff and jitter, honouring
// Retry-After. They are reported with OnWarning until the loop has been
// failing for failureEscalation, then with an advisory OnError
// (utils.PersistentVendorFailure): an outage that lasts must be reported, and
// the host must not restart an adapter that is still retrying.
func (a *Office365Adapter) getWithRetry(url string, what string, fs *failureState, giveUpAfter time.Duration) ([]byte, http.Header, error) {
	ctx := a.stopCtx
	var deadline time.Time
	if giveUpAfter > 0 {
		deadline = time.Now().Add(giveUpAfter)
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	var lastErr error
	for attempt := 1; ; attempt++ {
		if a.doStop.IsSet() {
			return nil, nil, errStopped
		}
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			if lastErr == nil {
				lastErr = &apiError{err: context.DeadlineExceeded, transient: true}
			}
			return nil, nil, lastErr
		}
		body, header, err := a.get(ctx, url)
		var ae *apiError
		if err == nil || !errors.As(err, &ae) || !ae.transient {
			return body, header, err
		}

		wait := a.backoff(attempt, ae.retryAfter)
		now := time.Now()
		ae.notBefore = now.Add(wait)
		lastErr = err
		escalated := false
		if d := fs.failingFor(now); d >= a.conf.failureEscalation {
			// Advisory: this loop keeps retrying after the report.
			a.conf.ClientOptions.OnError(utils.PersistentVendorFailure(fmt.Errorf("office365 %s failing for %s: %v", what, d.Round(time.Second), err)))
			// Start a new period so a host that keeps the adapter running
			// after OnError isn't flooded with errors.
			fs.restart(now)
			escalated = true
		}
		pause := wait
		if !deadline.IsZero() {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return nil, nil, err
			}
			if pause > remaining {
				pause = remaining
			}
		}
		if !escalated {
			a.conf.ClientOptions.OnWarning(fmt.Sprintf("office365 %s failed, retrying in %s: %v", what, wait.Round(time.Millisecond), err))
		}
		if a.doStop.WaitFor(pause) {
			return nil, nil, errStopped
		}
	}
}

// backoff returns how long to wait before retrying after the n-th consecutive
// transient failure of a request: an exponential delay with jitter, so that
// adapters failing together don't retry in lockstep, or the server's
// Retry-After when it is longer.
func (a *Office365Adapter) backoff(n int, retryAfter time.Duration) time.Duration {
	d := a.conf.retryBaseDelay
	for i := 1; i < n && d < a.conf.retryMaxDelay; i++ {
		d *= 2
	}
	if d > a.conf.retryMaxDelay {
		d = a.conf.retryMaxDelay
	}
	d = d/2 + time.Duration(rand.Int63n(int64(d/2)+1))
	if retryAfter > a.conf.maxRetryAfter {
		retryAfter = a.conf.maxRetryAfter
	}
	if retryAfter > d {
		d = retryAfter
	}
	return d
}

// get issues one GET to the Management API and classifies its failure.
func (a *Office365Adapter) get(ctx context.Context, url string) ([]byte, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, nil, &apiError{err: fmt.Errorf("http.NewRequest(): %v", err)}
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.httpClient.Do(req)
	if err != nil {
		if a.doStop.IsSet() {
			return nil, nil, errStopped
		}
		var ae *apiError
		if errors.As(err, &ae) {
			return nil, nil, ae
		}
		return nil, nil, &apiError{
			err:       fmt.Errorf("http.Client.Do(): %v", err),
			transient: !isCredentialError(err),
		}
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		if a.doStop.IsSet() {
			return nil, nil, errStopped
		}
		return nil, nil, &apiError{
			err:        fmt.Errorf("failed to read response body: %v", err),
			transient:  true,
			retryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		}
	}

	if resp.StatusCode == http.StatusOK {
		return body, resp.Header, nil
	}
	return nil, nil, &apiError{
		err:        fmt.Errorf("%s\nREQUEST: %s\nRESPONSE: %s", resp.Status, url, string(body)),
		transient:  resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500,
		retryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		gone:       isContentGone(resp.StatusCode, body),
	}
}

// isCredentialError reports whether a request failed because the token
// endpoint refused the credentials (an expired secret, a deleted app...), which
// retrying won't fix. Throttling or an error on the token endpoint's side is
// transient.
func isCredentialError(err error) bool {
	var re *oauth2.RetrieveError
	if !errors.As(err, &re) || re.Response == nil {
		return false
	}
	return isCredentialStatus(re.Response.StatusCode)
}

func isCredentialStatus(code int) bool {
	return code >= 400 && code < 500 && code != http.StatusTooManyRequests
}

// isContentGone reports whether a content request failed because the blob
// doesn't exist or has expired (AF20050, AF20051, AF20052).
func isContentGone(status int, body []byte) bool {
	if status == http.StatusNotFound || status == http.StatusGone {
		return true
	}
	if status != http.StatusBadRequest {
		return false
	}
	code := gjson.GetBytes(body, "error.code").String()
	return code == "AF20050" || code == "AF20051" || code == "AF20052"
}

// parseRetryAfter parses a Retry-After header given either as seconds or as an
// HTTP date. An absent or unparseable value yields 0.
func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
		if secs < 0 {
			return 0
		}
		// Saturate before converting seconds so a large valid header cannot
		// overflow and bypass the caller's Retry-After cap.
		if secs > int64(time.Duration(1<<63-1)/time.Second) {
			return time.Duration(1<<63 - 1)
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}
