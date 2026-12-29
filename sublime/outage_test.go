package usp_sublime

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
			start := time.Now().UTC().Truncate(time.Microsecond)
			a := &SublimeAdapter{
				conf: SublimeConfig{
					ClientOptions: options,
					BaseURL:       "https://sublime.example.com",
					PollInterval:  defaultPollInterval,
				},
				uspClient:  sink,
				httpClient: client,
				doStop:     utils.NewEvent(),
				now:        time.Now,
				start:      start,
				cursor:     start,
				dedupe:     map[string]time.Time{},
			}
			a.wgSenders.Add(1)
			go a.fetchEvents()
			return func() { a.Close() }
		},
		// Newest first, in pages by offset.
		Serve: func(v *outagetest.Vendor, r *http.Request) any {
			q := r.URL.Query()
			from, _ := time.Parse(time.RFC3339Nano, q.Get("created_at[gte]"))
			to, err := time.Parse(time.RFC3339Nano, q.Get("created_at[lt]"))
			records := v.Records(func(ts time.Time) bool {
				return !ts.Before(from) && (err != nil || ts.Before(to))
			})
			slices.Reverse(records)
			offset, _ := strconv.Atoi(q.Get("offset"))
			limit, _ := strconv.Atoi(q.Get("limit"))
			records = records[min(offset, len(records)):]
			events := []utils.Dict{}
			for _, ts := range records[:min(limit, len(records))] {
				id := ts.UTC().Format(time.RFC3339Nano)
				events = append(events, utils.Dict{"id": id, "created_at": id})
			}
			return utils.Dict{"events": events}
		},
		RecordTime: func(record utils.Dict) time.Time {
			ts, _ := time.Parse(time.RFC3339Nano, record["created_at"].(string))
			return ts
		},
	})
}
