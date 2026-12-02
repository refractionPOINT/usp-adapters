package usp_1password

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

const (
	auditURL = "/api/v1/auditevents"
	itemsURL = "/api/v1/itemusages"
	usersURL = "/api/v1/signinattempts"
)

type opRequest struct {
	Limit     int    `json:"limit,omitempty"`
	StartTime string `json:"start_time,omitempty"`
	EndTime   string `json:"end_time,omitempty"`
	Cursor    string `json:"cursor,omitempty"`
}

var URL = map[string]string{
	"business":   "https://events.1password.com",
	"enterprise": "https://events.ent.1password.com",
	"ca":         "https://events.1password.ca",
	"eu":         "https://events.1password.eu",
}

// defaultPollInterval is how long fetchEvents idles between polling ticks once
// it has drained all immediately-available pages.
const defaultPollInterval = 30 * time.Second

// uspSink is the subset of *uspclient.Client the adapter depends on. Expressing
// it as an interface lets tests substitute an in-memory sink for the real
// LimaCharlie client.
type uspSink interface {
	Ship(message *protocol.DataMessage, timeout time.Duration) error
	Drain(timeout time.Duration) error
	Close() ([]*protocol.DataMessage, error)
}

type OnePasswordAdapter struct {
	conf       OnePasswordConfig
	uspClient  uspSink
	httpClient *http.Client

	endpoint     string
	pollInterval time.Duration

	// mode selects the legacy Events API or the Events API v3.
	mode apiMode
	// v3 holds the v3 timings (overridable in tests) and v3 state that only
	// the single v3 poller goroutine touches.
	v3 v3Timings
	// v3state is the v3 poller's state, kept for inspection once stopped.
	v3state *v3Poller

	chStopped chan struct{}
	wgSenders sync.WaitGroup
	doStop    *utils.Event

	ctx context.Context
}

type OnePasswordConfig struct {
	ClientOptions uspclient.ClientOptions `json:"client_options" yaml:"client_options"`
	// Token is a legacy Events API (v1/v2) bearer token. Setting it selects
	// the legacy mode.
	Token string `json:"token" yaml:"token"`
	// Endpoint is a region key (business, enterprise, ca, eu) or an https://
	// base URL. Required in both modes.
	Endpoint string `json:"endpoint" yaml:"endpoint"`
	// ClientID and ClientSecret are the client credentials of a 1Password
	// OAuth application with the "View audit events" scope. Setting them
	// selects the Events API v3 mode.
	ClientID     string `json:"client_id" yaml:"client_id"`
	ClientSecret string `json:"client_secret" yaml:"client_secret"`
	// Account is the 1Password account ID to read events from in v3 mode.
	// Defaults to "-", the account that owns the OAuth application.
	Account string `json:"account" yaml:"account"`
}

// apiMode is which 1Password Events API the adapter talks to.
type apiMode int

const (
	modeLegacy apiMode = iota
	modeV3
)

// defaultAccount selects the account that owns the OAuth application.
const defaultAccount = "-"

var reAccount = regexp.MustCompile(`^[A-Za-z0-9]+$`)

func (c *OnePasswordConfig) Validate() error {
	if err := c.ClientOptions.Validate(); err != nil {
		return fmt.Errorf("client_options: %v", err)
	}
	mode, err := c.mode()
	if err != nil {
		return err
	}
	if c.Endpoint == "" {
		return errors.New("missing endpoint")
	}
	_, ok := URL[c.Endpoint]
	if !strings.HasPrefix(c.Endpoint, "https://") && !ok {
		return fmt.Errorf("invalid endpoint, not https or in %v", URL)
	}
	if mode == modeV3 {
		if _, err := v3BaseURL(c.Endpoint); err != nil {
			return err
		}
	}
	return nil
}

// mode works out which API the config selects and checks the credential
// fields for that mode.
func (c *OnePasswordConfig) mode() (apiMode, error) {
	hasOAuth := c.ClientID != "" || c.ClientSecret != ""
	if hasOAuth && c.Token != "" {
		return 0, errors.New("set either token (legacy Events API) or client_id/client_secret (Events API v3), not both")
	}
	if hasOAuth {
		if c.ClientID == "" {
			return 0, errors.New("missing client_id (required with client_secret for the Events API v3)")
		}
		if c.ClientSecret == "" {
			return 0, errors.New("missing client_secret (required with client_id for the Events API v3)")
		}
		if c.Account != "" && c.Account != defaultAccount && !reAccount.MatchString(c.Account) {
			return 0, fmt.Errorf("invalid account: must be %q or a 1Password account ID (letters and digits only)", defaultAccount)
		}
		return modeV3, nil
	}
	if c.Account != "" {
		return 0, errors.New("account is only used with client_id/client_secret (Events API v3)")
	}
	if c.Token == "" {
		return 0, errors.New("missing credentials: set client_id and client_secret (Events API v3) or token (legacy Events API)")
	}
	return modeLegacy, nil
}

// launchMode is the mode the adapter starts in. It is mode(), except that a
// config with no credential key at all starts in legacy mode, as the adapter
// always did before the Events API v3 was added: it polls and 1Password
// answers 401. Existing deployments with an empty token (hosted records
// saved before Validate() ran at save time, standalone configs) keep running
// exactly as before instead of failing to start. Validate() still refuses
// such a config.
func (c *OnePasswordConfig) launchMode() (apiMode, error) {
	if c.Token == "" && c.ClientID == "" && c.ClientSecret == "" && c.Account == "" {
		return modeLegacy, nil
	}
	return c.mode()
}

// account returns the account path segment for v3 requests.
func (c *OnePasswordConfig) account() string {
	if c.Account == "" {
		return defaultAccount
	}
	return c.Account
}

func NewOnePasswordpAdapter(ctx context.Context, conf OnePasswordConfig) (*OnePasswordAdapter, chan struct{}, error) {
	mode, err := conf.launchMode()
	if err != nil {
		return nil, nil, err
	}
	a := newAdapter(conf, mode)

	if err := a.resolveEndpoint(); err != nil {
		return nil, nil, err
	}

	uspClient, err := uspclient.NewClient(ctx, conf.ClientOptions)
	if err != nil {
		return nil, nil, err
	}
	a.uspClient = uspClient

	a.httpClient = newHTTPClient()

	a.start()

	return a, a.chStopped, nil
}

// newHTTPClient builds the HTTP client for both modes. It clones the default
// transport so HTTPS_PROXY / NO_PROXY are honoured (a bare http.Transport has
// no Proxy func), and stays on HTTP/1.1 like the previous transport.
func newHTTPClient() *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	// Turning ForceAttemptHTTP2 off is not enough: once the default transport
	// has been used, its TLS config (copied by Clone) offers "h2" over ALPN,
	// and a server that picks it breaks an HTTP/1.1-only connection. Drop the
	// h2 upgrade and offer only http/1.1.
	tr.ForceAttemptHTTP2 = false
	tr.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	if tr.TLSClientConfig == nil {
		tr.TLSClientConfig = &tls.Config{}
	}
	tr.TLSClientConfig.NextProtos = []string{"http/1.1"}
	return &http.Client{
		Timeout:   30 * time.Second,
		Transport: tr,
	}
}

// newAdapter builds an adapter with its default timings. The caller wires the
// USP client and the HTTP client, then calls start().
func newAdapter(conf OnePasswordConfig, mode apiMode) *OnePasswordAdapter {
	return &OnePasswordAdapter{
		conf:         conf,
		mode:         mode,
		ctx:          context.Background(),
		doStop:       utils.NewEvent(),
		pollInterval: defaultPollInterval,
		v3:           defaultV3Timings(),
	}
}

// resolveEndpoint turns the configured endpoint into the base URL of the
// selected API.
func (a *OnePasswordAdapter) resolveEndpoint() error {
	if a.mode == modeV3 {
		base, err := v3BaseURL(a.conf.Endpoint)
		if err != nil {
			return err
		}
		a.endpoint = base
		return nil
	}
	if strings.HasPrefix(a.conf.Endpoint, "https://") {
		a.endpoint = a.conf.Endpoint
	} else if v, ok := URL[a.conf.Endpoint]; ok {
		a.endpoint = v
	} else {
		return fmt.Errorf("not a valid api endpoint: %s", a.conf.Endpoint)
	}
	return nil
}

// start launches the polling goroutines for the selected mode.
func (a *OnePasswordAdapter) start() {
	a.chStopped = make(chan struct{})

	if a.mode == modeV3 {
		// Never follow redirects with the client credentials or the bearer
		// token: a 3xx is reported like any other non-200.
		a.httpClient.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		a.wgSenders.Add(1)
		go a.pollV3()
	} else {
		a.wgSenders.Add(3)
		go a.fetchEvents(auditURL)
		go a.fetchEvents(itemsURL)
		go a.fetchEvents(usersURL)
	}

	go func() {
		a.wgSenders.Wait()
		close(a.chStopped)
	}()
}

func (a *OnePasswordAdapter) Close() error {
	defer utils.StopBlockedProducers(a.uspClient)()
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

func (a *OnePasswordAdapter) fetchEvents(url string) {
	defer a.wgSenders.Done()
	defer a.conf.ClientOptions.DebugLog(fmt.Sprintf("fetching of %s events exiting", url))

	lastCursor := ""
	for !a.doStop.WaitFor(a.pollInterval) {
		// The 1Password Events API uses cursor pagination and returns
		// a has_more flag indicating that more data is immediately
		// available to fetch. Keep draining until has_more is false (or
		// we are asked to stop) before going idle again, otherwise we
		// only fetch one page (up to `limit` events) per polling tick
		// and fall permanently behind on busy accounts.
		for {
			// The makeOneRequest function handles error
			// handling and fatal error handling.
			prevCursor := lastCursor
			items, newCursor, hasMore := a.makeOneRequest(url, lastCursor)
			lastCursor = newCursor

			for _, item := range items {
				// Every 1Password event carries a required RFC3339
				// `timestamp` field; use the event's own time and only
				// fall back to ingestion time if it is missing or
				// unparseable.
				tsMs := uint64(time.Now().UnixNano() / int64(time.Millisecond))
				if ts, ok := item.GetString("timestamp"); ok {
					if t, err := time.Parse(time.RFC3339Nano, ts); err == nil {
						tsMs = uint64(t.UnixNano() / int64(time.Millisecond))
					}
				}
				msg := &protocol.DataMessage{
					JsonPayload: item,
					TimestampMs: tsMs,
				}
				if err := a.uspClient.Ship(msg, 10*time.Second); err != nil {
					if err == uspclient.ErrorBufferFull {
						a.conf.ClientOptions.OnWarning("stream falling behind")
						err = a.uspClient.Ship(msg, 1*time.Hour)
					}
					if err == nil {
						continue
					}
					if err != uspclient.ErrorClosed {
						a.conf.ClientOptions.OnError(fmt.Errorf("Ship(): %v", err))
					}
					a.doStop.Set()
					return
				}
			}

			if !hasMore || a.doStop.IsSet() {
				break
			}
			// Defensive: only keep draining if the cursor actually
			// advanced. A has_more response that repeats the previous
			// cursor would spin tightly, and an empty cursor would make
			// the next request reset the stream back to "now" (losing
			// our position). In either case, stop and resume next tick.
			if newCursor == "" || newCursor == prevCursor {
				break
			}
		}
	}
}

func (a *OnePasswordAdapter) makeOneRequest(url string, lastCursor string) ([]utils.Dict, string, bool) {
	// Prepare the request body.
	reqData := opRequest{}
	if lastCursor != "" {
		reqData.Cursor = lastCursor
	} else {
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("requesting from %s starting now", url))
		reqData.StartTime = time.Now().Format(time.RFC3339)
		reqData.Limit = 1000
	}
	b, err := json.Marshal(reqData)
	if err != nil {
		a.doStop.Set()
		return nil, "", false
	}

	// Prepare the request.
	req, err := http.NewRequest("POST", fmt.Sprintf("%s%s", a.endpoint, url), bytes.NewBuffer(b))
	if err != nil {
		a.doStop.Set()
		return nil, "", false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", a.conf.Token))

	// Issue the request.
	resp, err := a.httpClient.Do(req)
	if err != nil {
		a.conf.ClientOptions.OnError(fmt.Errorf("http.Client.Do(): %v", err))
		return nil, lastCursor, false
	}
	defer resp.Body.Close()

	// Evaluate if success.
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		a.conf.ClientOptions.OnWarning(fmt.Sprintf("1password api non-200: %s\nREQUEST: %s\nRESPONSE: %s", resp.Status, string(b), string(body)))
		return nil, lastCursor, false
	}

	// Parse the response.
	respData := utils.Dict{}
	jsonDecoder := json.NewDecoder(resp.Body)
	if err := jsonDecoder.Decode(&respData); err != nil {
		a.conf.ClientOptions.OnError(fmt.Errorf("1password api invalid json: %v", err))
		return nil, lastCursor, false
	}

	// Report if a cursor was returned as well as the items, and whether
	// the API indicates more data is immediately available to fetch.
	lastCursor = respData.FindOneString("cursor")
	items, _ := respData.GetListOfDict("items")
	hasMore, _ := respData.GetBool("has_more")
	return items, lastCursor, hasMore
}
