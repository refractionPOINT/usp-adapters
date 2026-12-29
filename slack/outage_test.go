package usp_slack

import (
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/usp-adapters/internal/outagetest"
	"github.com/refractionPOINT/usp-adapters/utils"
)

func TestOutage(t *testing.T) {
	outagetest.TestFeed(t, outagetest.Feed{
		PollInterval:     defaultPollInterval,
		CatchUp:          maxErrorBackoff + time.Minute,
		MayRepeat:        true,
		QuietOnOtherJSON: true,
		Start: func(client *http.Client, options uspclient.ClientOptions, sink *outagetest.Sink) func() {
			a := &SlackAdapter{
				conf:         SlackConfig{ClientOptions: options},
				uspClient:    sink,
				httpClient:   client,
				apiURL:       "https://slack.example.com/audit/v1/logs",
				pollInterval: defaultPollInterval,
				doStop:       utils.NewEvent(),
			}
			a.wgSenders.Add(1)
			go func() {
				defer a.wgSenders.Done()
				a.fetchEvents()
			}()
			return func() { a.Close() }
		},
		// Newest first, in pages whose cursor is the time of their last record.
		Serve: func(v *outagetest.Vendor, r *http.Request) any {
			q := r.URL.Query()
			oldest, _ := strconv.ParseInt(q.Get("oldest"), 10, 64)
			before, err := strconv.ParseInt(q.Get("cursor"), 10, 64)
			records := v.Records(func(ts time.Time) bool {
				return ts.Unix() >= oldest && (err != nil || ts.Unix() < before)
			})
			slices.Reverse(records)
			next := ""
			if len(records) > 100 {
				records = records[:100]
				next = strconv.FormatInt(records[99].Unix(), 10)
			}
			entries := []utils.Dict{}
			for _, ts := range records {
				entries = append(entries, utils.Dict{"id": ts.String(), "date_create": ts.Unix()})
			}
			return utils.Dict{"entries": entries, "response_metadata": utils.Dict{"next_cursor": next}}
		},
		RecordTime: func(record utils.Dict) time.Time {
			ts, _ := record.GetInt("date_create")
			return time.Unix(int64(ts), 0)
		},
	})
}
