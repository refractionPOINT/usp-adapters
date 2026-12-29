package usp_proofpoint_tap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

const (
	logsEndpoint   = "https://tap-api-v2.proofpoint.com/v2/siem/all"
	queryInterval  = 60
	warnDedupeSize = 100000

	// overlapPeriod is re-read by every request, to catch late records.
	overlapPeriod = 2 * time.Minute

	// The API refuses requests that start more than 7 days ago or that span
	// more than an hour. Both limits keep a margin.
	maxLookback = 7*24*time.Hour - 5*time.Minute
	maxWindow   = 59 * time.Minute

	// minWindow is the narrowest window a backlog is read in. See window.
	minWindow = 5 * time.Minute
)

// uspSink is the subset of *uspclient.Client the adapter depends on. Expressing
// it as an interface lets tests substitute an in-memory sink for the real
// LimaCharlie client; *uspclient.Client satisfies it unchanged.
type uspSink interface {
	Ship(message *protocol.DataMessage, timeout time.Duration) error
	Drain(timeout time.Duration) error
	Close() ([]*protocol.DataMessage, error)
}

type ProofpointTapAdapter struct {
	conf       ProofpointTapConfig
	uspClient  uspSink
	httpClient *http.Client

	apiURL       string
	pollInterval time.Duration

	chStopped chan struct{}
	wgSenders sync.WaitGroup
	doStop    *utils.Event

	messageDedupe map[string]int64
	clickDedupe   map[string]int64

	// answered is set by the first good answer of the API.
	answered bool
	// window is the most time one request may span. It halves when a request
	// fails and doubles when one works, so that a backlog too large to be
	// answered in one piece is still read.
	window time.Duration
}

type ProofpointTapConfig struct {
	ClientOptions uspclient.ClientOptions `json:"client_options" yaml:"client_options"`
	Principal     string                  `json:"principal" yaml:"principal"`
	Secret        string                  `json:"secret" yaml:"secret"`

	// URL overrides the SIEM endpoint queried. Empty means the standard
	// Proofpoint TAP endpoint (https://tap-api-v2.proofpoint.com/v2/siem/all).
	URL string `json:"url" yaml:"url"`

	// PollInterval overrides the wait between polls of the SIEM endpoint. It
	// is not settable through a config file; it exists as a seam for tests.
	// Zero means the default (60 seconds).
	PollInterval time.Duration `json:"-" yaml:"-"`
}

func (c *ProofpointTapConfig) Validate() error {
	if err := c.ClientOptions.Validate(); err != nil {
		return fmt.Errorf("client_options: %v", err)
	}
	if c.Principal == "" {
		return errors.New("missing principal")
	}
	if c.Secret == "" {
		return errors.New("missing secret")
	}
	return nil
}

func NewProofpointTapAdapter(ctx context.Context, conf ProofpointTapConfig) (*ProofpointTapAdapter, chan struct{}, error) {
	return newProofpointTapAdapter(ctx, conf, nil)
}

// newProofpointTapAdapter is the implementation behind NewProofpointTapAdapter.
// When sink is non-nil it is used in place of a real LimaCharlie client -- the
// seam tests use to capture shipped events.
func newProofpointTapAdapter(ctx context.Context, conf ProofpointTapConfig, sink uspSink) (*ProofpointTapAdapter, chan struct{}, error) {
	if err := conf.Validate(); err != nil {
		return nil, nil, err
	}

	a := &ProofpointTapAdapter{
		conf:          conf,
		doStop:        utils.NewEvent(),
		messageDedupe: make(map[string]int64),
		clickDedupe:   make(map[string]int64),
		apiURL:        conf.URL,
		pollInterval:  conf.PollInterval,
		window:        maxWindow,
	}
	if a.apiURL == "" {
		a.apiURL = logsEndpoint
	}
	if a.pollInterval <= 0 {
		a.pollInterval = queryInterval * time.Second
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

	a.httpClient = &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			Dial: (&net.Dialer{
				Timeout: 10 * time.Second,
			}).Dial,
		},
	}

	a.chStopped = make(chan struct{})
	a.wgSenders.Add(1)
	go a.fetchEvents()
	go func() {
		a.wgSenders.Wait()
		close(a.chStopped)
	}()

	return a, a.chStopped, nil
}

func (a *ProofpointTapAdapter) Close() error {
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

func (a *ProofpointTapAdapter) fetchEvents() {
	defer a.wgSenders.Done()
	defer a.conf.ClientOptions.DebugLog(fmt.Sprintf("fetching of %s events exiting", a.apiURL))

	since := time.Now()

	for !a.doStop.WaitFor(a.pollInterval) {
		items, newSince, _ := a.makeOneRequest(since)
		since = newSince
		if items == nil {
			continue
		}

		for _, item := range items {
			msg := &protocol.DataMessage{
				JsonPayload: item,
				TimestampMs: uint64(time.Now().UnixNano() / int64(time.Millisecond)),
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
	}
}

// requestFailed reports a failed request. The caller keeps its place and asks
// again at the next poll. status is 0 if there was no response.
func (a *ProofpointTapAdapter) requestFailed(err error, status int) {
	a.window = max(a.window/2, minWindow)
	a.conf.ClientOptions.OnError(utils.VendorRequestError(err, a.answered, status))
}

func (a *ProofpointTapAdapter) makeOneRequest(since time.Time) ([]utils.Dict, time.Time, error) {
	var newItems []utils.Dict

	sinceWithOverlap := since.Add(-overlapPeriod).UTC()
	end := time.Now().UTC()

	if oldest := end.Add(-maxLookback); sinceWithOverlap.Before(oldest) {
		a.conf.ClientOptions.OnWarning(fmt.Sprintf("proofpoint tap api only goes back 7 days, skipping %s to %s", sinceWithOverlap.Format(time.RFC3339), oldest.Format(time.RFC3339)))
		sinceWithOverlap = oldest
	}
	if end.Sub(sinceWithOverlap) > a.window {
		end = sinceWithOverlap.Add(a.window)
	}
	sinceWithOverlapUnix := sinceWithOverlap.Unix()

	url := fmt.Sprintf("%s?format=json&interval=%s/%s", a.apiURL, sinceWithOverlap.Format(time.RFC3339), end.Format(time.RFC3339))

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		a.doStop.Set()
		return nil, since, err
	}

	req.Header.Set("Accept", "application/json")
	req.SetBasicAuth(a.conf.Principal, a.conf.Secret)

	resp, err := a.httpClient.Do(req)
	if err != nil {
		a.requestFailed(fmt.Errorf("http.Client.Do(): %v", err), 0)
		return nil, since, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusOK {
		a.requestFailed(fmt.Errorf("proofpoint tap api non-200: %s\nRESPONSE: %s", resp.Status, string(body)), resp.StatusCode)
		return nil, since, err
	}
	if err != nil {
		a.requestFailed(fmt.Errorf("read body error: %v", err), resp.StatusCode)
		return nil, since, err
	}

	var response struct {
		QueryEndTime      time.Time    `json:"queryEndTime"`
		MessagesDelivered []utils.Dict `json:"messagesDelivered"`
		MessagesBlocked   []utils.Dict `json:"messagesBlocked"`
		ClicksPermitted   []utils.Dict `json:"clicksPermitted"`
		ClicksBlocked     []utils.Dict `json:"clicksBlocked"`
	}

	err = json.Unmarshal(body, &response)
	if err == nil && response.QueryEndTime.IsZero() {
		// Without it there is no place to continue from.
		err = errors.New("missing queryEndTime")
	}
	if err != nil {
		a.requestFailed(fmt.Errorf("proofpoint tap api invalid json: %v", err), resp.StatusCode)
		return nil, since, err
	}
	a.answered = true
	a.window = min(a.window*2, maxWindow)

	for _, event := range response.MessagesDelivered {
		guid, _ := event["GUID"].(string)

		if _, seen := a.messageDedupe[guid]; seen {
			continue
		}

		a.messageDedupe[guid] = time.Now().Unix()
		event["eventType"] = "message_delivered"
		newItems = append(newItems, event)
	}

	for _, event := range response.MessagesBlocked {
		guid, _ := event["GUID"].(string)

		if _, seen := a.messageDedupe[guid]; seen {
			continue
		}

		a.messageDedupe[guid] = time.Now().Unix()
		event["eventType"] = "message_blocked"
		newItems = append(newItems, event)
	}

	for k, v := range a.messageDedupe {
		if v < sinceWithOverlapUnix {
			delete(a.messageDedupe, k)
		}
	}

	if len(a.messageDedupe) > warnDedupeSize {
		a.conf.ClientOptions.OnWarning(fmt.Sprintf("message dedupe map size: %d", len(a.messageDedupe)))
	}

	for _, event := range response.ClicksPermitted {
		id, _ := event["id"].(string)

		if _, seen := a.clickDedupe[id]; seen {
			continue
		}

		a.clickDedupe[id] = time.Now().Unix()
		event["eventType"] = "click_permitted"
		newItems = append(newItems, event)
	}

	for _, event := range response.ClicksBlocked {
		id, _ := event["id"].(string)

		if _, seen := a.clickDedupe[id]; seen {
			continue
		}

		a.clickDedupe[id] = time.Now().Unix()
		event["eventType"] = "click_blocked"
		newItems = append(newItems, event)
	}

	for k, v := range a.clickDedupe {
		if v < sinceWithOverlapUnix {
			delete(a.clickDedupe, k)
		}
	}

	if len(a.clickDedupe) > warnDedupeSize {
		a.conf.ClientOptions.OnWarning(fmt.Sprintf("click dedupe map size: %d", len(a.clickDedupe)))
	}

	return newItems, response.QueryEndTime, nil
}
