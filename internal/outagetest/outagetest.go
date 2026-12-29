// Package outagetest checks that a polling adapter keeps its place through an
// outage of its vendor.
//
// It runs the adapter the way an embedder does, on the virtual clock of
// testing/synctest: an OnError that is not advisory ends the adapter, and a new
// one starts a little later. The vendor creates records at a steady rate,
// whether or not it can be reached.
package outagetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/require"
)

const (
	// RecordInterval is the time between two records of the vendor.
	RecordInterval = 20 * time.Second

	restartDelay = 30 * time.Second
)

// Feed is one feed of an adapter, and the vendor API behind it.
type Feed struct {
	// PollInterval is the time between two polls when all is well.
	PollInterval time.Duration
	// CatchUp is how long after an outage everything must be collected.
	CatchUp time.Duration
	// MayRepeat is set when an outage between two pages may ship the records of
	// the earlier pages again.
	MayRepeat bool
	// NoTimeout is set when the client of the adapter does not time out.
	NoTimeout bool

	// Start starts an adapter that sends its requests to client.
	Start func(client *http.Client, options uspclient.ClientOptions, sink *Sink) (stop func())
	// Serve returns the JSON of the vendor's answer to a request, or a Failure.
	Serve func(v *Vendor, r *http.Request) any
	// RecordTime returns the creation time of a shipped record.
	RecordTime func(record utils.Dict) time.Time
}

// Failure is how a request fails.
type Failure func(r *http.Request) (*http.Response, error)

// Answer fails a request with a status and a body.
func Answer(status int, body string) Failure {
	return func(*http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		w.WriteHeader(status)
		w.WriteString(body)
		return w.Result(), nil
	}
}

// Unreachable fails a request before there is any response.
func Unreachable(*http.Request) (*http.Response, error) {
	return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
}

// Hang never answers a request.
func Hang(r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

// BreakOff fails a request halfway through the body of its response.
func BreakOff(status int) Failure {
	return func(r *http.Request) (*http.Response, error) {
		resp, _ := Answer(status, "")(r)
		resp.Body = io.NopCloser(io.MultiReader(strings.NewReader(`{"data": [`), iotest.ErrReader(errors.New("connection reset by peer"))))
		return resp, nil
	}
}

// Vendor is an API that creates a record every RecordInterval.
type Vendor struct {
	serve   func(v *Vendor, r *http.Request) any
	created time.Time // of the first record

	mu   sync.Mutex
	fail func() Failure // nil when the API is up
}

// Fail makes every request from now on fail, or work again if f is nil.
func (v *Vendor) Fail(f Failure) {
	if f == nil {
		v.failWith(nil)
		return
	}
	v.failWith(func() Failure { return f })
}

// failWith decides, per request, how the requests from now on fail.
func (v *Vendor) failWith(fail func() Failure) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.fail = fail
}

// Records returns the creation times of the existing records that match, oldest
// first.
func (v *Vendor) Records(match func(created time.Time) bool) []time.Time {
	out := []time.Time{}
	for ts := v.created; !ts.After(time.Now()); ts = ts.Add(RecordInterval) {
		if match(ts) {
			out = append(out, ts)
		}
	}
	return out
}

func (v *Vendor) RoundTrip(r *http.Request) (*http.Response, error) {
	v.mu.Lock()
	var failure Failure
	if v.fail != nil {
		failure = v.fail()
	}
	v.mu.Unlock()
	if failure != nil {
		return failure(r)
	}
	answer := v.serve(v, r)
	if failure, ok := answer.(Failure); ok {
		return failure(r)
	}
	w := httptest.NewRecorder()
	err := json.NewEncoder(w).Encode(answer)
	return w.Result(), err
}

// Sink collects what the adapters ship.
type Sink struct {
	mu      sync.Mutex
	records []utils.Dict
}

func (s *Sink) Ship(m *protocol.DataMessage, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, m.JsonPayload)
	return nil
}

func (s *Sink) Drain(time.Duration) error               { return nil }
func (s *Sink) Close() ([]*protocol.DataMessage, error) { return nil, nil }

// Host runs one adapter at a time and restarts it after a fatal error.
type Host struct {
	feed Feed
	sink Sink

	mu              sync.Mutex
	advisory, fatal []error
}

func (h *Host) run(ctx context.Context, client *http.Client) {
	for ctx.Err() == nil {
		failed := make(chan struct{}, 1)
		stop := h.feed.Start(client, uspclient.ClientOptions{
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
		}, &h.sink)
		select {
		case <-ctx.Done():
		case <-failed:
		}
		stop()
		select {
		case <-ctx.Done():
		case <-time.After(restartDelay):
		}
	}
}

// Reports returns the errors reported so far.
func (h *Host) Reports() (advisory, fatal []error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]error(nil), h.advisory...), append([]error(nil), h.fatal...)
}

// RequireCollected requires the records created at the times in want to be
// shipped, and to be shipped once unless repeats are allowed.
func (h *Host) RequireCollected(t *testing.T, want []time.Time, mayRepeat bool) {
	t.Helper()
	h.sink.mu.Lock()
	shipped := map[int64]int{}
	for _, record := range h.sink.records {
		shipped[h.feed.RecordTime(record).Unix()]++
	}
	h.sink.mu.Unlock()

	require.NotEmpty(t, want)
	missing, repeated := 0, 0
	for _, ts := range want {
		switch n := shipped[ts.Unix()]; {
		case n == 0:
			missing++
		case n > 1:
			repeated++
		}
	}
	require.Zero(t, missing, "records skipped, of %d", len(want))
	if !mayRepeat {
		require.Zero(t, repeated, "records shipped more than once, of %d", len(want))
	}
}

// Run runs test on the virtual clock, against a vendor and a host that just
// started one adapter. Requests fail with fail from the start if it is not nil.
func Run(t *testing.T, feed Feed, fail Failure, test func(t *testing.T, v *Vendor, h *Host)) {
	synctest.Test(t, func(t *testing.T) {
		v := &Vendor{serve: feed.Serve, created: time.Now().Truncate(time.Second)}
		v.Fail(fail)
		h := &Host{feed: feed}
		client := &http.Client{Transport: v}
		if !feed.NoTimeout {
			client.Timeout = 30 * time.Second
		}

		ctx, cancel := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			h.run(ctx, client)
		}()
		defer func() {
			cancel()
			<-stopped
			// Event.WaitFor leaves its timer goroutine asleep for the rest of
			// its wait, and a bubble must not end before its goroutines.
			time.Sleep(time.Hour)
		}()
		test(t, v, h)
	})
}

// TestFeed runs every check on a feed.
func TestFeed(t *testing.T, feed Feed) {
	t.Run("loses no records", func(t *testing.T) { testLosesNoRecords(t, feed) })
	t.Run("loses no records between pages", func(t *testing.T) { testLosesNoRecordsBetweenPages(t, feed) })
	t.Run("rejected request is fatal", func(t *testing.T) { testRejectedIsFatal(t, feed) })
	t.Run("never answered is fatal", func(t *testing.T) { testNeverAnsweredIsFatal(t, feed) })
}

// Every record created before, during and after an outage is collected.
func testLosesNoRecords(t *testing.T, feed Feed) {
	outages := []struct {
		name string
		fail Failure
	}{
		{name: "408", fail: Answer(http.StatusRequestTimeout, "")},
		{name: "429", fail: Answer(http.StatusTooManyRequests, "")},
		{name: "500", fail: Answer(http.StatusInternalServerError, "")},
		{name: "503", fail: Answer(http.StatusServiceUnavailable, "")},
		{name: "unreachable", fail: Unreachable},
		{name: "timeout", fail: Hang},
		{name: "200 breaks off", fail: BreakOff(http.StatusOK)},
		{name: "503 breaks off", fail: BreakOff(http.StatusServiceUnavailable)},
		{name: "200 is not JSON", fail: Answer(http.StatusOK, "<html>Down for maintenance</html>")},
		{name: "200 is not a result", fail: Answer(http.StatusOK, `{"message": "try again later"}`)},
	}
	for _, o := range outages {
		if o.name == "timeout" && feed.NoTimeout {
			continue
		}
		for _, length := range []time.Duration{5 * time.Minute, 3 * time.Hour} {
			t.Run(o.name+"/"+length.String(), func(t *testing.T) {
				Run(t, feed, nil, func(t *testing.T, v *Vendor, h *Host) {
					// Records from before the outage are still unread.
					time.Sleep(10*time.Minute - time.Second)
					v.Fail(o.fail)
					time.Sleep(length)
					v.Fail(nil)
					want := v.Records(func(ts time.Time) bool { return ts.After(v.created) })
					time.Sleep(feed.CatchUp)

					h.RequireCollected(t, want, false)
					advisory, fatal := h.Reports()
					require.Empty(t, fatal, "an outage must not restart the adapter")
					require.NotEmpty(t, advisory, "an outage must be reported")
				})
			})
		}
	}
}

// The vendor fails again while the backlog of a long outage is being read, after
// some of its pages were answered.
func testLosesNoRecordsBetweenPages(t *testing.T, feed Feed) {
	failures := map[string]Failure{
		"503":                 Answer(http.StatusServiceUnavailable, ""),
		"200 breaks off":      BreakOff(http.StatusOK),
		"200 is not a result": Answer(http.StatusOK, `{"message": "try again later"}`),
	}
	for name, failure := range failures {
		for answers := 1; answers <= 3; answers++ {
			t.Run(fmt.Sprintf("%s/after %d", name, answers), func(t *testing.T) {
				Run(t, feed, nil, func(t *testing.T, v *Vendor, h *Host) {
					time.Sleep(10 * time.Minute)
					v.Fail(Unreachable)
					time.Sleep(8 * time.Hour)
					left := answers
					v.failWith(func() Failure {
						if left > 0 {
							left--
							return nil
						}
						return failure
					})
					time.Sleep(20 * time.Minute)
					v.Fail(nil)
					want := v.Records(func(ts time.Time) bool { return ts.After(v.created) })
					time.Sleep(feed.CatchUp)

					h.RequireCollected(t, want, feed.MayRepeat)
					_, fatal := h.Reports()
					require.Empty(t, fatal, "an outage must not restart the adapter")
				})
			})
		}
	}
}

// An error that waiting cannot fix is fatal, also after good answers.
func testRejectedIsFatal(t *testing.T, feed Feed) {
	for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			Run(t, feed, nil, func(t *testing.T, v *Vendor, h *Host) {
				time.Sleep(10*time.Minute - time.Second)
				advisory, fatal := h.Reports()
				require.Empty(t, append(advisory, fatal...))
				v.Fail(Answer(status, ""))
				time.Sleep(feed.PollInterval + time.Second)

				advisory, fatal = h.Reports()
				require.Empty(t, advisory)
				require.NotEmpty(t, fatal)
			})
		})
	}
}

// An adapter that was never answered may be misconfigured, for example with a
// wrong address. That is not an outage to wait out.
func testNeverAnsweredIsFatal(t *testing.T, feed Feed) {
	failures := map[string]Failure{
		"503":             Answer(http.StatusServiceUnavailable, ""),
		"429":             Answer(http.StatusTooManyRequests, ""),
		"unreachable":     Unreachable,
		"200 breaks off":  BreakOff(http.StatusOK),
		"200 is not JSON": Answer(http.StatusOK, "<html></html>"),
	}
	for name, failure := range failures {
		t.Run(name, func(t *testing.T) {
			Run(t, feed, failure, func(t *testing.T, v *Vendor, h *Host) {
				time.Sleep(time.Hour)
				advisory, fatal := h.Reports()
				require.Empty(t, advisory)
				require.Greater(t, len(fatal), 1, "every instance reports it")
			})
		})
	}
}
