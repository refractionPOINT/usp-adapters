package usp_sentinelone

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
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
)

// outageVendor is a SentinelOne API that creates one record per minute, whether
// or not it can be reached, and honors the createdAt filters of the requests.
type outageVendor struct {
	created time.Time // of the first record

	mu   sync.Mutex
	fail func(path string) (status int, err error) // nil when the API is up
}

// setFailure makes every request to a path fail with the returned status or
// network error. A path for which it returns neither works.
func (v *outageVendor) setFailure(fail func(path string) (int, error)) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.fail = fail
}

// records returns the creation times of the records that exist by now.
func (v *outageVendor) records() []time.Time {
	out := []time.Time{}
	for ts := v.created; !ts.After(time.Now()); ts = ts.Add(time.Minute) {
		out = append(out, ts)
	}
	return out
}

func (v *outageVendor) RoundTrip(r *http.Request) (*http.Response, error) {
	v.mu.Lock()
	fail := v.fail
	v.mu.Unlock()
	w := httptest.NewRecorder()
	if fail != nil {
		status, err := fail(r.URL.Path)
		if err != nil {
			return nil, err
		}
		if status != 0 {
			w.WriteHeader(status)
			return w.Result(), nil
		}
	}

	if r.URL.Path == unifiedAlertsEndpoint {
		var body uamBody
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			return nil, err
		}
		window := uamRequest{Body: body}.window()
		nodes := []map[string]interface{}{}
		for _, ts := range v.records() {
			if ts.UnixMilli() >= window.Start && ts.UnixMilli() <= window.End {
				nodes = append(nodes, uamAlert(ts.Format(s1TimeFormat), ts.Format(s1TimeFormat)))
			}
		}
		err := json.NewEncoder(w).Encode(uamPage(nodes, false, ""))
		return w.Result(), err
	}

	q := r.URL.Query()
	within := func(key string, ok func(bound time.Time) bool) bool {
		bound, err := time.Parse(s1TimeFormat, q.Get(key))
		return err != nil || ok(bound)
	}
	data := []map[string]interface{}{}
	for _, ts := range v.records() {
		if within("createdAt__gte", func(b time.Time) bool { return !ts.Before(b) }) &&
			within("createdAt__gt", ts.After) &&
			within("createdAt__lte", func(b time.Time) bool { return !ts.After(b) }) {
			id := ts.Format(s1TimeFormat)
			data = append(data, map[string]interface{}{"id": id, "createdAt": id, "updatedAt": id})
		}
	}
	err := json.NewEncoder(w).Encode(map[string]interface{}{"data": data})
	return w.Result(), err
}

// outageHost runs the adapter the way an embedder does: any OnError that is not
// advisory ends the instance, and a new one starts from the same configuration
// a little later. All the instances ship to the same sink.
type outageHost struct {
	sink memorySink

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
func runOutageTest(t *testing.T, conf SentinelOneConfig, fail func(string) (int, error), test func(*testing.T, *outageVendor, *outageHost)) {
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

func allFail(status int, err error) func(string) (int, error) {
	return func(string) (int, error) { return status, err }
}

// Every record created before, during and after an outage longer than the
// retries is collected exactly once.
func TestOutageLosesNoRecords(t *testing.T) {
	unreachable := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("i/o timeout")}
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
		name   string
		status int
		err    error
	}{
		{"500", http.StatusInternalServerError, nil},
		{"502", http.StatusBadGateway, nil},
		{"503", http.StatusServiceUnavailable, nil},
		{"504", http.StatusGatewayTimeout, nil},
		{"429", http.StatusTooManyRequests, nil},
		{"unreachable", 0, unreachable},
	}
	for _, f := range feeds {
		for _, o := range outages {
			t.Run(f.eventType+"/"+o.name, func(t *testing.T) {
				runOutageTest(t, f.conf, nil, func(t *testing.T, v *outageVendor, h *outageHost) {
					// The outage starts right before a poll, so a whole
					// interval of records from before it is still unread.
					time.Sleep(3*outagePollInterval - time.Second)
					v.setFailure(allFail(o.status, o.err))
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
			})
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
				v.setFailure(allFail(status, nil))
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
	failures := map[string]func(string) (int, error){
		"wrong domain": allFail(0, &net.DNSError{Err: "no such host", Name: "example.sentinelone.net", IsNotFound: true}),
		"503":          allFail(http.StatusServiceUnavailable, nil),
	}
	for name, fail := range failures {
		t.Run(name, func(t *testing.T) {
			runOutageTest(t, SentinelOneConfig{CollectAgents: true, CollectUnifiedAlerts: true}, fail, func(t *testing.T, v *outageVendor, h *outageHost) {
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
			fail := func(path string) (int, error) {
				if path == broken {
					return http.StatusInternalServerError, nil
				}
				return 0, nil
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
