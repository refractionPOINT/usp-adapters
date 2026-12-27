package usp_sentinelone

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/require"
)

// The tests in this file run on synctest's virtual clock, so they use the
// default retry delays and realistic polling intervals and outage lengths.

const (
	activitiesPath = "/web/api/v2.1/activities"
	alertsPath     = "/web/api/v2.1/cloud-detection/alerts"
	threatsPath    = "/web/api/v2.1/threats"

	outagePollInterval = 10 * time.Minute
	hostRestartDelay   = 30 * time.Second

	// outagePageSize spreads the records of one poll over several pages.
	outagePageSize = 4
)

// failure is how a request fails, or nil when it works.
type failure func() (*http.Response, error)

// answers fails a request with a status and a body.
func answers(status int, body string) failure {
	return func() (*http.Response, error) {
		w := httptest.NewRecorder()
		w.WriteHeader(status)
		w.WriteString(body)
		return w.Result(), nil
	}
}

// unreachable fails a request before there is any response.
func unreachable(err error) failure {
	return func() (*http.Response, error) { return nil, err }
}

// breaksOff fails a request halfway through the body of its response.
func breaksOff(status int) failure {
	return func() (*http.Response, error) {
		resp, _ := answers(status, "")()
		resp.Body = io.NopCloser(io.MultiReader(strings.NewReader(`{"data": [`), iotest.ErrReader(errors.New("connection reset by peer"))))
		return resp, nil
	}
}

// always fails every request the same way.
func always(f failure) func(string) failure {
	return func(string) failure { return f }
}

// afterFirstPage lets the next request to each path through, then fails.
func afterFirstPage(f failure) func(string) failure {
	seen := map[string]bool{}
	return func(path string) failure {
		if !seen[path] {
			seen[path] = true
			return nil
		}
		return f
	}
}

// outageVendor is a SentinelOne API that creates one record per minute, whether
// or not it can be reached. It honors the createdAt filters of the requests and
// answers in pages, whose cursor is the last record they hold.
type outageVendor struct {
	created time.Time // of the first record

	mu   sync.Mutex
	fail func(path string) failure // nil when the API is up
}

// setFailure decides, by path, how the requests from now on fail.
func (v *outageVendor) setFailure(fail func(path string) failure) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.fail = fail
}

func (v *outageVendor) failureOf(path string) failure {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.fail == nil {
		return nil
	}
	return v.fail(path)
}

// records returns the creation times of the records that exist by now.
func (v *outageVendor) records() []time.Time {
	out := []time.Time{}
	for ts := v.created; !ts.After(time.Now()); ts = ts.Add(time.Minute) {
		out = append(out, ts)
	}
	return out
}

// page returns the page after cursor of the records that match, and the cursor
// of the next page, which is empty on the last one.
func (v *outageVendor) page(cursor string, match func(time.Time) bool) (ids []string, next string) {
	for _, ts := range v.records() {
		id := ts.Format(s1TimeFormat)
		if !match(ts) || id <= cursor {
			continue
		}
		if len(ids) == outagePageSize {
			return ids, ids[outagePageSize-1]
		}
		ids = append(ids, id)
	}
	return ids, ""
}

func (v *outageVendor) RoundTrip(r *http.Request) (*http.Response, error) {
	if fail := v.failureOf(r.URL.Path); fail != nil {
		return fail()
	}

	w := httptest.NewRecorder()
	if r.URL.Path == unifiedAlertsEndpoint {
		var req uamRequest
		if err := json.NewDecoder(r.Body).Decode(&req.Body); err != nil {
			return nil, err
		}
		window := req.window()
		ids, next := v.page(req.after(), func(ts time.Time) bool {
			return ts.UnixMilli() >= window.Start && ts.UnixMilli() <= window.End
		})
		nodes := []map[string]interface{}{}
		for _, id := range ids {
			nodes = append(nodes, uamAlert(id, id))
		}
		err := json.NewEncoder(w).Encode(uamPage(nodes, next != "", next))
		return w.Result(), err
	}

	q := r.URL.Query()
	within := func(key string, ok func(bound time.Time) bool) bool {
		bound, err := time.Parse(s1TimeFormat, q.Get(key))
		return err != nil || ok(bound)
	}
	ids, next := v.page(q.Get("cursor"), func(ts time.Time) bool {
		return within("createdAt__gte", func(b time.Time) bool { return !ts.Before(b) }) &&
			within("createdAt__gt", ts.After) &&
			within("createdAt__lte", func(b time.Time) bool { return !ts.After(b) })
	})
	data := []map[string]interface{}{}
	for _, id := range ids {
		data = append(data, map[string]interface{}{"id": id, "createdAt": id, "updatedAt": id})
	}
	err := json.NewEncoder(w).Encode(map[string]interface{}{
		"data":       data,
		"pagination": map[string]interface{}{"nextCursor": next},
	})
	return w.Result(), err
}

// outageHost runs the adapter the way an embedder does: any OnError that is not
// advisory ends the instance, and a new one starts from the same configuration
// a little later. All the instances ship to the same sink.
type outageHost struct {
	sink ackingSink

	mu       sync.Mutex
	advisory []error
	fatal    []error
}

func (h *outageHost) run(t *testing.T, ctx context.Context, conf SentinelOneConfig) {
	for ctx.Err() == nil {
		failed := make(chan struct{}, 1)
		conf.ClientOptions = uspclient.ClientOptions{
			OnWarning: func(string) {},
			DebugLog:  func(string) {},
			OnError: func(err error) {
				h.mu.Lock()
				defer h.mu.Unlock()
				if errors.Is(err, utils.ErrPersistentVendorFailure) {
					h.advisory = append(h.advisory, err)
					return
				}
				h.fatal = append(h.fatal, err)
				select {
				case failed <- struct{}{}:
				default:
				}
			},
		}
		a, _, err := newSentinelOneAdapter(context.Background(), conf, &h.sink)
		if err != nil {
			t.Error(err)
			return
		}
		select {
		case <-ctx.Done():
		case <-failed:
		}
		a.Close()
		select {
		case <-ctx.Done():
		case <-time.After(hostRestartDelay):
		}
	}
}

func (h *outageHost) reports() (advisory, fatal []error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]error(nil), h.advisory...), append([]error(nil), h.fatal...)
}

// runOutageTest runs test on the virtual clock against a vendor and a host that
// just started one adapter. Both stop when test returns.
func runOutageTest(t *testing.T, conf SentinelOneConfig, fail func(string) failure, test func(*testing.T, *outageVendor, *outageHost)) {
	synctest.Test(t, func(t *testing.T) {
		v := &outageVendor{created: time.Now().UTC(), fail: fail}
		realTransport := http.DefaultTransport
		http.DefaultTransport = v
		defer func() { http.DefaultTransport = realTransport }()

		conf.Domain = "example.sentinelone.net"
		conf.APIKey = "test-only"
		conf.TimeBetweenRequests = outagePollInterval
		conf.AgentsPollInterval = outagePollInterval

		h := &outageHost{}
		ctx, cancel := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			h.run(t, ctx, conf)
		}()
		defer func() {
			cancel()
			<-stopped
			// Event.WaitFor leaves its timer goroutine asleep for the rest of
			// the interval, and a bubble must not end before its goroutines.
			time.Sleep(outagePollInterval)
		}()
		test(t, v, h)
	})
}

// Every record created before, during and after an outage longer than the
// retries is collected exactly once.
func TestOutageLosesNoRecords(t *testing.T) {
	unavailable := answers(http.StatusServiceUnavailable, "")
	feeds := []struct {
		eventType string
		conf      SentinelOneConfig
	}{
		{"activities", SentinelOneConfig{URLs: activitiesPath}},
		{"alerts", SentinelOneConfig{URLs: alertsPath}},
		{"threats", SentinelOneConfig{URLs: threatsPath}},
		{unifiedAlertsEventType, SentinelOneConfig{URLs: activitiesPath, CollectUnifiedAlerts: true}},
		{agentsEventType, SentinelOneConfig{URLs: activitiesPath, CollectAgents: true}},
	}
	outages := []struct {
		name string
		fail func() func(path string) failure
		only string // the one feed that can fail this way, or all of them
	}{
		{name: "500", fail: func() func(string) failure { return always(answers(http.StatusInternalServerError, "")) }},
		{name: "502", fail: func() func(string) failure { return always(answers(http.StatusBadGateway, "")) }},
		{name: "503", fail: func() func(string) failure { return always(unavailable) }},
		{name: "504", fail: func() func(string) failure { return always(answers(http.StatusGatewayTimeout, "")) }},
		{name: "429", fail: func() func(string) failure { return always(answers(http.StatusTooManyRequests, "")) }},
		{name: "unreachable", fail: func() func(string) failure {
			return always(unreachable(&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("i/o timeout")}))
		}},
		{name: "200 breaks off", fail: func() func(string) failure { return always(breaksOff(http.StatusOK)) }},
		{name: "503 breaks off", fail: func() func(string) failure { return always(breaksOff(http.StatusServiceUnavailable)) }},
		{name: "between pages", fail: func() func(string) failure { return afterFirstPage(unavailable) }},
		{name: "graphql error", only: unifiedAlertsEventType, fail: func() func(string) failure {
			return always(answers(http.StatusOK, `{"errors": [{"message": "internal error"}]}`))
		}},
	}
	for _, f := range feeds {
		for _, o := range outages {
			if o.only != "" && o.only != f.eventType {
				continue
			}
			test := func(t *testing.T) {
				runOutageTest(t, f.conf, nil, func(t *testing.T, v *outageVendor, h *outageHost) {
					// The outage starts right before a poll, so a whole
					// interval of records from before it is still unread.
					time.Sleep(3*outagePollInterval - time.Second)
					v.setFailure(o.fail())
					time.Sleep(2 * time.Hour)
					v.setFailure(nil)
					want := v.records()
					// One interval to poll again, one more for the unified
					// alerts, which are read with a delay.
					time.Sleep(2*outagePollInterval + time.Minute)

					shipped := map[string]int{}
					for _, m := range h.sink.byEventType(f.eventType) {
						id, _ := m.JsonPayload["id"].(string)
						shipped[id]++
					}
					missing, repeated := 0, 0
					for _, ts := range want {
						switch n := shipped[ts.Format(s1TimeFormat)]; {
						case n == 0:
							missing++
						case n > 1:
							repeated++
						}
					}
					require.Zero(t, missing, "records skipped, of %d", len(want))
					require.Zero(t, repeated, "records shipped more than once, of %d", len(want))

					advisory, fatal := h.reports()
					require.Empty(t, fatal, "an outage must not restart the adapter")
					require.NotEmpty(t, advisory, "an outage must be reported")
					require.Contains(t, advisory[0].Error(), "failed after 3 attempts")
				})
			}
			t.Run(f.eventType+"/"+o.name, test)
			f.conf.Lookback, _ = newTestLookback()
			t.Run(f.eventType+"/"+o.name+"/lookback", test)
			f.conf.Lookback = nil
		}
	}
}

// An error that retrying cannot fix is fatal, also after successful answers.
func TestOutagePermanentErrorIsFatal(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			runOutageTest(t, SentinelOneConfig{CollectAgents: true, CollectUnifiedAlerts: true}, nil, func(t *testing.T, v *outageVendor, h *outageHost) {
				time.Sleep(2*outagePollInterval + time.Minute)
				require.NotEmpty(t, h.sink.byEventType("activities"))
				v.setFailure(always(answers(status, "")))
				time.Sleep(outagePollInterval)

				advisory, fatal := h.reports()
				require.Empty(t, advisory)
				require.NotEmpty(t, fatal)
				require.Contains(t, fatal[0].Error(), "unexpected status code")
			})
		})
	}
}

// An adapter that was never answered may be misconfigured, for example with a
// wrong domain. That is not an outage to wait out.
func TestOutageNeverAnsweredIsFatal(t *testing.T) {
	failures := map[string]failure{
		"wrong domain":   unreachable(&net.DNSError{Err: "no such host", Name: "example.sentinelone.net", IsNotFound: true}),
		"503":            answers(http.StatusServiceUnavailable, ""),
		"200 breaks off": breaksOff(http.StatusOK),
	}
	for name, fail := range failures {
		t.Run(name, func(t *testing.T) {
			runOutageTest(t, SentinelOneConfig{CollectAgents: true, CollectUnifiedAlerts: true}, always(fail), func(t *testing.T, v *outageVendor, h *outageHost) {
				time.Sleep(time.Hour)
				advisory, fatal := h.reports()
				require.Empty(t, advisory)
				require.NotEmpty(t, fatal)
				require.Contains(t, fatal[0].Error(), "failed after 3 attempts")
			})
		})
	}
}

// A feed that never works is reported as fatal even though the others work.
func TestOutageNeverAnsweredFeedIsNotHiddenByOthers(t *testing.T) {
	for _, broken := range []string{threatsPath, agentsEndpoint, unifiedAlertsEndpoint} {
		t.Run(strings.TrimPrefix(broken, "/web/api/v2.1/"), func(t *testing.T) {
			fail := func(path string) failure {
				if path == broken {
					return answers(http.StatusInternalServerError, "")
				}
				return nil
			}
			runOutageTest(t, SentinelOneConfig{CollectAgents: true, CollectUnifiedAlerts: true}, fail, func(t *testing.T, v *outageVendor, h *outageHost) {
				time.Sleep(time.Minute)
				require.NotEmpty(t, h.sink.byEventType("activities"))
				advisory, fatal := h.reports()
				require.Empty(t, advisory)
				require.NotEmpty(t, fatal)
			})
		})
	}
}
