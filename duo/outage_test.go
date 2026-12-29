package usp_duo

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	duoapi "github.com/duosecurity/duo_api_golang"
	duoadmin "github.com/duosecurity/duo_api_golang/admin"
	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/usp-adapters/internal/outagetest"
	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/require"
)

// outageFeed runs only the given loop of the adapter: each has its own place.
func outageFeed(fetch func(*DuoAdapter)) outagetest.Feed {
	return outagetest.Feed{
		// A rate limited request is repeated by the Duo client for about a
		// minute before it fails.
		PollInterval: time.Minute,
		CatchUp:      5 * time.Minute,
		MayRepeat:    true,
		NoTimeout:    true,
		Start: func(client *http.Client, options uspclient.ClientOptions, sink *outagetest.Sink) func() {
			api := duoapi.NewDuoApi("fake", "fake", "duo.example.com", "test")
			api.SetCustomHTTPClient(client)
			a := &DuoAdapter{
				conf:        DuoConfig{ClientOptions: options},
				uspClient:   sink,
				adminClient: duoadmin.New(*api),
				doStop:      utils.NewEvent(),
			}
			a.wgSenders.Add(1)
			go func() {
				defer a.wgSenders.Done()
				fetch(a)
			}()
			return func() { a.Close() }
		},
		// Authentication logs come newest first, and the cursor of a page is the
		// time of its last record. Administrator logs come oldest first, without
		// a cursor.
		Serve: func(v *outagetest.Vendor, r *http.Request) any {
			q := r.URL.Query()
			minTime, _ := strconv.ParseInt(q.Get("mintime"), 10, 64)
			auth := strings.HasSuffix(r.URL.Path, "/authentication")
			if !auth {
				minTime *= 1000
			}
			before, err := strconv.ParseInt(q.Get("next_offset"), 10, 64)
			records := v.Records(func(ts time.Time) bool {
				return ts.UnixMilli() >= minTime && (err != nil || ts.UnixMilli() < before)
			})
			limit := 1000
			if auth {
				limit = 100
				slices.Reverse(records)
			}
			metadata := utils.Dict{}
			if len(records) > limit {
				records = records[:limit]
				metadata["next_offset"] = []string{strconv.FormatInt(records[limit-1].UnixMilli(), 10)}
			}
			logs := []utils.Dict{}
			for _, ts := range records {
				logs = append(logs, utils.Dict{"timestamp": ts.Unix()})
			}
			if auth {
				return utils.Dict{"stat": "OK", "response": utils.Dict{"authlogs": logs, "metadata": metadata}}
			}
			return utils.Dict{"stat": "OK", "response": logs}
		},
		RecordTime: func(record utils.Dict) time.Time {
			ts, _ := record.GetInt("timestamp")
			return time.Unix(int64(ts), 0)
		},
	}
}

func TestOutage(t *testing.T) {
	t.Run("auth", func(t *testing.T) { outagetest.TestFeed(t, outageFeed((*DuoAdapter).fetchAuthLogs)) })
	t.Run("admin", func(t *testing.T) { outagetest.TestFeed(t, outageFeed((*DuoAdapter).fetchAdminLogs)) })
}

// A feed that never works is reported as fatal even though the other one works.
func TestOutageNeverAnsweredFeedIsNotHiddenByTheOther(t *testing.T) {
	for _, broken := range []string{"/authentication", "/administrator"} {
		t.Run(strings.TrimPrefix(broken, "/"), func(t *testing.T) {
			feed := outageFeed(func(a *DuoAdapter) {
				a.wgSenders.Add(1)
				go func() {
					defer a.wgSenders.Done()
					a.fetchAuthLogs()
				}()
				a.fetchAdminLogs()
			})
			serve := feed.Serve
			feed.Serve = func(v *outagetest.Vendor, r *http.Request) any {
				if strings.HasSuffix(r.URL.Path, broken) {
					// Slower than the other feed, which is answered first.
					time.Sleep(time.Second)
					return outagetest.Answer(http.StatusInternalServerError, "")
				}
				return serve(v, r)
			}
			outagetest.Run(t, feed, nil, func(t *testing.T, v *outagetest.Vendor, h *outagetest.Host) {
				time.Sleep(10 * time.Minute)
				advisory, fatal := h.Reports()
				require.Empty(t, advisory)
				require.NotEmpty(t, fatal)
			})
		})
	}
}
