package usp_hubspot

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
	})
}
