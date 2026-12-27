package usp_sentinelone

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

// lookbackPageLimit is the page size asked of the default feeds when a
// lookback is configured. The API's own default is 10 records, which would
// turn every re-read into a burst of small requests.
const lookbackPageLimit = "100"

var defaultURLs = []string{
	"/web/api/v2.1/activities",
	"/web/api/v2.1/cloud-detection/alerts",
	"/web/api/v2.1/threats",
}

// receiptSink is what a lookback needs from the LimaCharlie client on top of
// uspSink. *uspclient.Client satisfies it.
type receiptSink interface {
	utils.ReceiptObserver
	ShipWithReceipt(message *protocol.DataMessage, timeout time.Duration) (uspclient.AdmissionReceipt, error)
}

// firstStart is where the first poll of a feed starts without a start_time.
func (a *SentinelOneAdapter) firstStart(now time.Time, ordinary time.Duration) time.Time {
	if a.conf.Lookback != nil {
		return a.conf.Lookback.Start(now)
	}
	return now.Add(-ordinary)
}

// replayEvent pairs a record with the key it is remembered under. The key
// holds the creation time next to the id, and the whole record when there is
// no id, so that two different records never share one: a doubt repeats a
// record, it never drops one.
func (a *SentinelOneAdapter) replayEvent(endpoint string, event map[string]interface{}, msg *protocol.DataMessage) utils.ReplayEvent {
	alertInfo, _ := event["alertInfo"].(map[string]interface{})
	threatInfo, _ := event["threatInfo"].(map[string]interface{})

	// Ids that are not strings went through a float64 and may have lost digits.
	id, _ := event["id"].(string)
	if id == "" {
		id, _ = alertInfo["alertId"].(string)
	}
	if id == "" {
		raw, err := json.Marshal(event)
		if err != nil {
			return utils.ReplayEvent{Message: msg} // No key: always shipped.
		}
		id = string(raw)
	}

	// Not getTimestampElement: it may pick another field on the next read.
	createdAt := ""
	for _, m := range []map[string]interface{}{event, alertInfo, threatInfo} {
		if createdAt, _ = m["createdAt"].(string); createdAt != "" {
			break
		}
	}
	created, _ := time.Parse(time.RFC3339Nano, createdAt)

	return utils.ReplayEvent{
		Key:     a.conf.Lookback.Key(created, "sentinel_one", utils.LookbackSource(a.conf.Domain), endpoint, id, createdAt),
		Message: msg,
	}
}

// deliver ships the records of one page that were not delivered before, and
// returns once LimaCharlie acknowledged them. Only then are they remembered.
// It returns false when delivery failed; the adapter is stopping at that point.
func (a *SentinelOneAdapter) deliver(events []utils.ReplayEvent) bool {
	client := a.uspClient.(receiptSink) // Checked by the constructor.
	err := utils.DeliverLookback(a.deliverCtx, a.conf.Lookback, client, events, client.ShipWithReceipt, a.conf.ClientOptions.OnWarning)
	if err == nil {
		return true
	}
	if a.conf.ClientOptions.OnError != nil && !a.doStop.IsSet() && a.deliverCtx.Err() == nil && !errors.Is(err, uspclient.ErrorClosed) {
		a.conf.ClientOptions.OnError(fmt.Errorf("delivery: %v", err))
	}
	a.doStop.Set()
	return false
}
