package usp_hubspot

import (
	"errors"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/usp-adapters/internal/outagetest"
	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/require"
)

func outageFeed() outagetest.Feed {
	return outagetest.Feed{
		PollInterval: defaultPollInterval,
		CatchUp:      2 * time.Minute,
		Start: func(client *http.Client, options uspclient.ClientOptions, sink *outagetest.Sink) func() {
			a := &HubSpotAdapter{
				conf:         HubSpotConfig{ClientOptions: options},
				uspClient:    sink,
				httpClient:   client,
				apiURL:       "https://hubspot.example.com/audit-logs",
				pollInterval: defaultPollInterval,
				doStop:       utils.NewEvent(),
				dedupe:       map[string]int64{},
			}
			a.wgSenders.Add(1)
			go a.fetchEvents()
			return func() { a.Close() }
		},
		// Newest first, in pages whose cursor is an offset.
		Serve: func(v *outagetest.Vendor, r *http.Request) any {
			q := r.URL.Query()
			after, _ := time.Parse(time.RFC3339, q.Get("occurredAfter"))
			before, _ := time.Parse(time.RFC3339, q.Get("occurredBefore"))
			records := v.Records(func(ts time.Time) bool { return !ts.Before(after) && ts.Before(before) })
			slices.Reverse(records)
			offset, _ := strconv.Atoi(q.Get("after"))
			records = records[min(offset, len(records)):]
			paging := utils.Dict{}
			if len(records) > 50 {
				records = records[:50]
				paging["next"] = utils.Dict{"after": strconv.Itoa(offset + 50)}
			}
			results := []utils.Dict{}
			for _, ts := range records {
				id := ts.UTC().Format(time.RFC3339)
				results = append(results, utils.Dict{"id": id, "occurredAt": id})
			}
			return utils.Dict{"results": results, "paging": paging}
		},
		RecordTime: func(record utils.Dict) time.Time {
			ts, _ := time.Parse(time.RFC3339, record["occurredAt"].(string))
			return ts
		},
	}
}

func TestOutage(t *testing.T) {
	outagetest.TestFeed(t, outageFeed())
}

// The backlog of a long outage is not collected in memory all at once.
func TestOutageLongBacklogIsReadInPieces(t *testing.T) {
	feed := outageFeed()
	serve := feed.Serve
	var longest atomic.Int64
	feed.Serve = func(v *outagetest.Vendor, r *http.Request) any {
		after, _ := time.Parse(time.RFC3339, r.URL.Query().Get("occurredAfter"))
		before, _ := time.Parse(time.RFC3339, r.URL.Query().Get("occurredBefore"))
		longest.Store(max(longest.Load(), int64(before.Sub(after))))
		return serve(v, r)
	}
	outagetest.Run(t, feed, nil, func(t *testing.T, v *outagetest.Vendor, h *outagetest.Host) {
		time.Sleep(10 * time.Minute)
		v.Fail(outagetest.Unreachable)
		time.Sleep(4 * 24 * time.Hour)
		v.Fail(nil)
		want := v.Records(func(time.Time) bool { return true })
		time.Sleep(5 * time.Minute)
		h.RequireCollected(t, want, false)
		require.LessOrEqual(t, time.Duration(longest.Load()), maxScan)
	})
}

// Close does not wait for the rest of a long scan.
func TestStopDuringScan(t *testing.T) {
	a := &HubSpotAdapter{
		conf:   HubSpotConfig{ClientOptions: testClientOptions(t)},
		apiURL: "https://hubspot.example.com/audit-logs",
		doStop: utils.NewEvent(),
		dedupe: map[string]int64{},
	}
	requests := 0
	a.httpClient = &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		requests++
		a.doStop.Set()
		if requests > 1 {
			return nil, errors.New("asked for another page after the stop")
		}
		return outagetest.Answer(http.StatusOK, `{"results": [{"id": "1"}], "paging": {"next": {"after": "2"}}}`)(r)
	})}
	require.Nil(t, a.makeOneRequest(time.Now()))
	require.Equal(t, 1, requests)
	require.Empty(t, a.dedupe, "records that are not shipped must not be marked as seen")
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
