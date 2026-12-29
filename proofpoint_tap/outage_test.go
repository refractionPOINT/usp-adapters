package usp_proofpoint_tap

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/usp-adapters/internal/outagetest"
	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/require"
)

// outageFeed polls a TAP API with the limits of the real one: a request spans
// 30 seconds to an hour and starts at most 7 days ago. An answer takes longer the
// more time it spans, and does not come in time for more than tooLarge.
func outageFeed(tooLarge time.Duration) outagetest.Feed {
	return outagetest.Feed{
		PollInterval: queryInterval * time.Second,
		CatchUp:      20 * time.Minute,
		Start: func(client *http.Client, options uspclient.ClientOptions, sink *outagetest.Sink) func() {
			a := &ProofpointTapAdapter{
				conf:          ProofpointTapConfig{ClientOptions: options},
				uspClient:     sink,
				httpClient:    client,
				apiURL:        "https://tap.example.com/v2/siem/all",
				pollInterval:  queryInterval * time.Second,
				doStop:        utils.NewEvent(),
				messageDedupe: map[string]int64{},
				clickDedupe:   map[string]int64{},
				window:        maxWindow,
			}
			a.wgSenders.Add(1)
			go a.fetchEvents()
			return func() { a.Close() }
		},
		Serve: func(v *outagetest.Vendor, r *http.Request) any {
			from, to, _ := strings.Cut(r.URL.Query().Get("interval"), "/")
			start, err1 := time.Parse(time.RFC3339, from)
			end, err2 := time.Parse(time.RFC3339, to)
			span := end.Sub(start)
			if err1 != nil || err2 != nil || span < 30*time.Second || span > time.Hour || time.Since(start) > 7*24*time.Hour {
				return outagetest.Answer(http.StatusBadRequest, "The requested interval is invalid")
			}
			if span > tooLarge {
				return outagetest.Failure(outagetest.Hang)
			}
			time.Sleep(time.Duration(float64(span) / float64(tooLarge) * float64(29*time.Second)))
			// Each record is in one of the four categories.
			categories := []string{catMessagesDelivered, catMessagesBlocked, catClicksPermitted, catClicksBlocked}
			answer := map[string]any{"queryEndTime": to}
			for _, category := range categories {
				answer[category] = []utils.Dict{}
			}
			for _, ts := range v.Records(func(ts time.Time) bool { return !ts.Before(start) && !ts.After(end) }) {
				id := ts.UTC().Format(time.RFC3339)
				category := categories[ts.Unix()/int64(outagetest.RecordInterval/time.Second)%4]
				answer[category] = append(answer[category].([]utils.Dict), utils.Dict{"GUID": id, "id": id})
			}
			return answer
		},
		RecordTime: func(record utils.Dict) time.Time {
			ts, _ := time.Parse(time.RFC3339, record["id"].(string))
			return ts
		},
	}
}

func TestOutage(t *testing.T) {
	outagetest.TestFeed(t, outageFeed(time.Hour))
}

// An answer without a queryEndTime does not say where to continue from.
func TestOutageAnswerWithoutEndTime(t *testing.T) {
	outagetest.Run(t, outageFeed(time.Hour), nil, func(t *testing.T, v *outagetest.Vendor, h *outagetest.Host) {
		time.Sleep(10 * time.Minute)
		v.Fail(outagetest.Answer(http.StatusOK, `{"message": "try again later"}`))
		time.Sleep(time.Hour)
		v.Fail(nil)
		want := v.Records(func(time.Time) bool { return true })
		time.Sleep(20 * time.Minute)
		h.RequireCollected(t, want, false)
		_, fatal := h.Reports()
		require.Empty(t, fatal)
	})
}

// A backlog that is too large to be answered an hour at a time is read in
// smaller pieces, even if a normal poll is already close to what the API can
// answer in time: it spans about 3.5 minutes here.
func TestOutageLargeBacklog(t *testing.T) {
	for _, tooLarge := range []time.Duration{4 * time.Minute, 6 * time.Minute, 9 * time.Minute, 15 * time.Minute} {
		for _, length := range []time.Duration{time.Minute, 10 * time.Minute, 3 * time.Hour} {
			t.Run(tooLarge.String()+"/"+length.String(), func(t *testing.T) {
				outagetest.Run(t, outageFeed(tooLarge), nil, func(t *testing.T, v *outagetest.Vendor, h *outagetest.Host) {
					time.Sleep(time.Hour)
					advisory, fatal := h.Reports()
					require.Empty(t, append(advisory, fatal...), "a normal poll must work")
					v.Fail(outagetest.Unreachable)
					time.Sleep(length)
					v.Fail(nil)
					time.Sleep(4*length + 20*time.Minute)

					caughtUp := time.Now().Add(-5 * time.Minute)
					h.RequireCollected(t, v.Records(caughtUp.After), false)
					_, fatal = h.Reports()
					require.Empty(t, fatal)
				})
			})
		}
	}
}

// After an outage longer than the API goes back, collection continues from the
// oldest records it still has.
func TestOutageLongerThanLookback(t *testing.T) {
	outagetest.Run(t, outageFeed(time.Hour), nil, func(t *testing.T, v *outagetest.Vendor, h *outagetest.Host) {
		time.Sleep(10 * time.Minute)
		v.Fail(outagetest.Unreachable)
		time.Sleep(8 * 24 * time.Hour)
		v.Fail(nil)
		oldest := time.Now().Add(-maxLookback + queryInterval*time.Second)
		want := v.Records(func(ts time.Time) bool { return ts.After(oldest) })
		time.Sleep(6 * time.Hour)
		h.RequireCollected(t, want, false)
		_, fatal := h.Reports()
		require.Empty(t, fatal, "the API must not be asked for more than it allows")
	})
}
