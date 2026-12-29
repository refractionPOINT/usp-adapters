package usp_duo

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"

	"github.com/duosecurity/duo_api_golang"
	duoadmin "github.com/duosecurity/duo_api_golang/admin"
)

const (
	inTenYears              = 10 * 365 * 24 * time.Hour
	maxContinuationFailures = 8
)

type uspSink interface {
	Ship(*protocol.DataMessage, time.Duration) error
	Drain(time.Duration) error
	Close() ([]*protocol.DataMessage, error)
}

type DuoAdapter struct {
	conf        DuoConfig
	uspClient   uspSink
	duoClient   *duoapi.DuoApi
	adminClient *duoadmin.Client

	chStopped chan struct{}
	wgSenders sync.WaitGroup
	doStop    *utils.Event

	ctx context.Context
	// pollInterval is an internal test seam; zero uses the normal one-minute poll.
	pollInterval time.Duration
}

type DuoConfig struct {
	ClientOptions  uspclient.ClientOptions `json:"client_options" yaml:"client_options"`
	IntegrationKey string                  `json:"integration_key" yaml:"integration_key"`
	SecretKey      string                  `json:"secret_key" yaml:"secret_key"`
	APIHostname    string                  `json:"api_hostname" yaml:"api_hostname"`
}

func (c *DuoConfig) Validate() error {
	if err := c.ClientOptions.Validate(); err != nil {
		return fmt.Errorf("client_options: %v", err)
	}
	if c.IntegrationKey == "" {
		return errors.New("missing integration_key")
	}
	if c.SecretKey == "" {
		return errors.New("missing secret_key")
	}
	if c.APIHostname == "" {
		return errors.New("missing api_hostname")
	}
	return nil
}

func NewDuoAdapter(ctx context.Context, conf DuoConfig) (*DuoAdapter, chan struct{}, error) {
	var err error
	a := &DuoAdapter{
		conf:   conf,
		ctx:    context.Background(),
		doStop: utils.NewEvent(),
	}

	a.uspClient, err = uspclient.NewClient(ctx, conf.ClientOptions)
	if err != nil {
		return nil, nil, err
	}

	a.duoClient = duoapi.NewDuoApi(a.conf.IntegrationKey, a.conf.SecretKey, a.conf.APIHostname, "limacharlie", duoapi.SetTimeout(15*time.Second))
	a.adminClient = duoadmin.New(*a.duoClient)

	a.chStopped = make(chan struct{})

	a.wgSenders.Add(1)
	go func() {
		defer a.wgSenders.Done()
		a.fetchAuthLogs()
	}()
	a.wgSenders.Add(1)
	go func() {
		defer a.wgSenders.Done()
		a.fetchAdminLogs()
	}()

	go func() {
		a.wgSenders.Wait()
		close(a.chStopped)
	}()

	return a, a.chStopped, nil
}

func (a *DuoAdapter) Close() error {
	defer utils.StopBlockedProducers(a.uspClient)()
	a.conf.ClientOptions.DebugLog("closing")
	a.doStop.Set()
	a.wgSenders.Wait()
	err1 := a.uspClient.Drain(1 * time.Minute)
	_, err2 := utils.CloseUSP(a.uspClient, a.conf.ClientOptions)

	if err1 != nil {
		return err1
	}

	return err2
}

func (a *DuoAdapter) pollDelay() time.Duration {
	if a.pollInterval > 0 {
		return a.pollInterval
	}
	return time.Minute
}

// checkStat returns an error for an answer that is not a result. Taken for the
// last page, it would end the scan early.
func checkStat(stat string) error {
	if stat != "OK" {
		return fmt.Errorf("unexpected answer from Duo API: stat %q", stat)
	}
	return nil
}

// requestError returns err, a failed request, as it is reported. The Duo client
// only gives the status of the response in the text of its error.
func requestError(name string, err error, answered bool) error {
	status := 0
	_, _ = fmt.Sscanf(err.Error(), "invalid HTTP response code from Duo API: [%d]", &status)
	return utils.VendorRequestError(fmt.Errorf("%s: %v", name, err), answered, status)
}

func (a *DuoAdapter) fetchAuthLogs() {
	minTime := time.Now()
	window := inTenYears
	var results *duoadmin.AuthLogResult
	var err error
	var next func(*url.Values)
	pendingTime := minTime
	continuationFailures := 0
	answered := false
	wait := time.Duration(0)
	for !a.doStop.WaitFor(wait) {
		wait = a.pollDelay()

		if next == nil {
			results, err = a.adminClient.GetAuthLogs(minTime, window)
		} else {
			results, err = a.adminClient.GetAuthLogs(minTime, window, next)
		}
		if err == nil {
			err = checkStat(results.Stat)
		}
		resLen := 0
		if err == nil {
			resLen = len(results.Response.Logs)
		}
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("fetch from auth api: %v %p => %d: %v", minTime, next, resLen, err))
		if err != nil {
			a.conf.ClientOptions.OnError(requestError("GetAuthLogs", err, answered))
			if next != nil {
				continuationFailures++
				if continuationFailures >= maxContinuationFailures {
					next = nil
					continuationFailures = 0
				}
			}
			continue
		}
		answered = true
		continuationFailures = 0
		for _, al := range results.Response.Logs {
			msg := &protocol.DataMessage{
				JsonPayload: al,
				TimestampMs: uint64(time.Now().UnixNano() / int64(time.Millisecond)),
			}
			if err := a.uspClient.Ship(msg, 10*time.Second); err != nil {
				if err == uspclient.ErrorBufferFull {
					a.conf.ClientOptions.OnWarning("stream falling behind")
					err = a.uspClient.Ship(msg, 1*time.Hour)
				}
				if err != nil {
					if err != uspclient.ErrorClosed {
						a.conf.ClientOptions.OnError(fmt.Errorf("Ship(): %v", err))
					}
					a.doStop.Set()
					return
				}
			}
			// Then we must use the time in the last response.
			// This logic is based on https://github.com/duosecurity/duo_log_sync/blob/master/duologsync/producer/producer.py#L159
			// Ideally we use iso timestamp that could have ms.
			if its, ok := utils.Dict(al).GetString("isotimestamp"); ok {
				nt, err := time.Parse(time.RFC3339, its)
				if err == nil {
					if candidate := nt.Add(time.Millisecond); candidate.After(pendingTime) {
						pendingTime = candidate
					}
				} else {
					a.conf.ClientOptions.DebugLog(fmt.Sprintf("failed to get next time from iso: %#v", al))
				}
			} else if ts, ok := utils.Dict(al).GetInt("timestamp"); ok {
				// Otherwise we use the timestamp in seconds.
				if candidate := time.Unix(int64(ts), 0).Add(time.Second); candidate.After(pendingTime) {
					pendingTime = candidate
				}
			} else {
				a.conf.ClientOptions.DebugLog(fmt.Sprintf("failed to get next time: %#v", al))
			}
		}
		next = results.Response.Metadata.GetNextOffset()
		if next == nil {
			minTime = pendingTime
		} else {
			// Drain the chain immediately, holding its original time bounds.
			wait = 0
		}
	}
}

func (a *DuoAdapter) fetchAdminLogs() {
	minTime := time.Now()
	var results *duoadmin.AdminLogResult
	var err error
	var next func(*url.Values)
	pendingTime := minTime
	continuationFailures := 0
	answered := false
	wait := time.Duration(0)
	for !a.doStop.WaitFor(wait) {
		wait = a.pollDelay()

		if next == nil {
			results, err = a.adminClient.GetAdminLogs(minTime)
		} else {
			results, err = a.adminClient.GetAdminLogs(minTime, next)
		}
		if err == nil {
			err = checkStat(results.Stat)
		}
		logLen := 0
		if results != nil {
			logLen = len(results.Logs)
		}
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("fetch from admin api: %v %p => %d: %v", minTime, next, logLen, err))
		if err != nil {
			a.conf.ClientOptions.OnError(requestError("GetAdminLogs", err, answered))
			if next != nil {
				continuationFailures++
				if continuationFailures >= maxContinuationFailures {
					next = nil
					continuationFailures = 0
				}
			}
			continue
		}
		answered = true
		continuationFailures = 0
		for _, al := range results.Logs {
			msg := &protocol.DataMessage{
				JsonPayload: al,
				TimestampMs: uint64(time.Now().UnixNano() / int64(time.Millisecond)),
			}
			if err := a.uspClient.Ship(msg, 10*time.Second); err != nil {
				if err == uspclient.ErrorBufferFull {
					a.conf.ClientOptions.OnWarning("stream falling behind")
					err = a.uspClient.Ship(msg, 1*time.Hour)
				}
				if err != nil {
					if err != uspclient.ErrorClosed {
						a.conf.ClientOptions.OnError(fmt.Errorf("Ship(): %v", err))
					}
					a.doStop.Set()
					return
				}
			}
			// Then we must use the time in the last response.
			// This logic is based on https://github.com/duosecurity/duo_log_sync/blob/master/duologsync/producer/producer.py#L159
			// Ideally we use iso timestamp that could have ms.
			if its, ok := utils.Dict(al).GetString("isotimestamp"); ok {
				nt, err := time.Parse(time.RFC3339, its)
				if err == nil {
					if candidate := nt.Add(time.Second); candidate.After(pendingTime) {
						pendingTime = candidate
					}
				} else {
					a.conf.ClientOptions.DebugLog(fmt.Sprintf("failed to get next time from iso: %#v", al))
				}
			} else if ts, ok := utils.Dict(al).GetInt("timestamp"); ok {
				// Otherwise we use the timestamp in seconds.
				if candidate := time.Unix(int64(ts), 0).Add(time.Second); candidate.After(pendingTime) {
					pendingTime = candidate
				}
			} else {
				a.conf.ClientOptions.DebugLog(fmt.Sprintf("failed to get next time: %#v", al))
			}
		}
		next = results.Logs.GetNextOffset(time.Now().Add(inTenYears))
		if next == nil {
			minTime = pendingTime
		} else {
			// Drain the chain immediately, holding its original time bounds.
			wait = 0
		}
	}
}
