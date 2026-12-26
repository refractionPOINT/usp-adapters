//go:build windows || darwin || linux || solaris || netbsd || openbsd || freebsd
// +build windows darwin linux solaris netbsd openbsd freebsd

package usp_bigquery

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/civil"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/credguard"
	"github.com/refractionPOINT/usp-adapters/utils"
)

type BigQueryAdapter struct {
	conf      BigQueryConfig
	client    *bigquery.Client
	dataset   *bigquery.Dataset
	table     *bigquery.Table
	isStop    uint32
	wg        sync.WaitGroup
	uspClient *uspclient.Client
	ctx       context.Context
	cancel    context.CancelFunc
}

func (bq *BigQueryConfig) Validate() error {
	if bq.ProjectId == "" {
		return errors.New("missing project_id")
	}
	// this will usually be th same as projectID but could be different if using outside project dataset such as a public data set
	if bq.BigQueryProject == "" {
		return errors.New("missing bigquery project name")
	}
	if bq.DatasetName == "" {
		return errors.New("missing dataset_name")
	}
	if bq.TableName == "" {
		return errors.New("missing table_name")
	}
	if bq.SqlQuery == "" {
		return errors.New("missing sql query")
	}
	interval, err := bq.queryInterval()
	if err != nil {
		return err
	}
	if interval <= 0 && !bq.IsOneTimeLoad {
		return errors.New("query_interval must be longer than 0")
	}
	return nil
}

// queryInterval is the time to wait between two runs of the query. A one-time
// load has no second run and may leave it out.
func (bq *BigQueryConfig) queryInterval() (time.Duration, error) {
	if bq.QueryInterval == "" {
		if bq.IsOneTimeLoad {
			return 0, nil
		}
		return 0, errors.New("missing query_interval")
	}
	d, err := time.ParseDuration(bq.QueryInterval)
	if err != nil {
		return 0, fmt.Errorf("invalid query_interval, use a duration such as 30s, 15m or 1h: %w", err)
	}
	return d, nil
}

func NewBigQueryAdapter(ctx context.Context, conf BigQueryConfig) (*BigQueryAdapter, chan struct{}, error) {
	queryInterval, err := conf.queryInterval()
	if err != nil {
		return nil, nil, err
	}

	// Create bq cancellable context
	ctx, cancel := context.WithCancel(context.Background())
	bq := &BigQueryAdapter{
		conf:   conf,
		ctx:    ctx,
		cancel: cancel,
	}

	if bq.conf.ServiceAccountCreds == "" {
		if bq.client, err = bigquery.NewClient(context.Background(), bq.conf.ProjectId); err != nil {
			return nil, nil, err
		}
	} else if bq.conf.ServiceAccountCreds == "-" {
		if bq.client, err = bigquery.NewClient(context.Background(), bq.conf.ProjectId, option.WithoutAuthentication()); err != nil {
			return nil, nil, err
		}
	} else {
		credOpt, cerr := credguard.CredentialOption(bq.conf.ServiceAccountCreds)
		if cerr != nil {
			return nil, nil, cerr
		}
		if bq.client, err = bigquery.NewClient(context.Background(), bq.conf.ProjectId, credOpt); err != nil {
			return nil, nil, err
		}
	}

	bq.dataset = bq.client.Dataset(bq.conf.DatasetName)
	bq.table = bq.dataset.Table(bq.conf.TableName)

	bq.uspClient, err = uspclient.NewClient(ctx, conf.ClientOptions)
	if err != nil {
		return nil, nil, err
	}

	chStopped := make(chan struct{})
	bq.wg.Add(1)
	go func() {
		defer bq.wg.Done()
		defer close(chStopped)

		for {
			err = bq.lookupAndSend(bq.ctx)
			if err != nil {
				// A closed client is the adapter shutting down, not a failure.
				if !errors.Is(err, uspclient.ErrorClosed) {
					bq.conf.ClientOptions.OnError(fmt.Errorf("bigquery error: %v", err))
				}
				return
			}
			if bq.conf.IsOneTimeLoad {
				return
			}

			select {
			case <-time.After(queryInterval):
			case <-bq.ctx.Done():
				return
			}
		}
	}()

	return bq, chStopped, nil
}

func (bq *BigQueryAdapter) lookupAndSend(ctx context.Context) error {
	q := bq.client.Query(bq.conf.SqlQuery)
	it, err := q.Read(ctx)
	if err != nil {
		return err
	}

	errChan, rowsChan := make(chan error), make(chan map[string]interface{}, 5000)
	go func() {
		defer close(rowsChan)
		for {
			var row []bigquery.Value

			err := it.Next(&row)
			if errors.Is(err, iterator.Done) {
				break
			}
			if err != nil {
				errChan <- err
				return
			}

			select {
			// The schema of the result, known once a row was read.
			case rowsChan <- recordToJSON(it.Schema, row):
			case <-ctx.Done():
				return
			}
		}
	}()

	doneChan := make(chan struct{})
	go func() {
		defer close(doneChan)
		for row := range rowsChan {
			// Check the context's Done channel before calling Next
			select {
			case <-ctx.Done():
				return
			default:
			}

			msg := &protocol.DataMessage{
				JsonPayload: row,
				TimestampMs: uint64(time.Now().UnixMilli()),
			}

			if err := bq.uspClient.Ship(msg, 10*time.Second); err != nil {
				if errors.Is(err, uspclient.ErrorBufferFull) {
					bq.conf.ClientOptions.OnWarning("stream falling behind")
					err = bq.uspClient.Ship(msg, 1*time.Hour)
				}
				if err != nil {
					if err != uspclient.ErrorClosed {
						bq.conf.ClientOptions.OnError(fmt.Errorf("ship(): %v", err))
					}
					errChan <- err
					return
				}
			}
		}
	}()

	select {
	case <-doneChan:
		return nil
	case err = <-errChan:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}

}

// recordToJSON names the values of a row, or of a RECORD, after their fields.
func recordToJSON(schema bigquery.Schema, values []bigquery.Value) map[string]interface{} {
	record := make(map[string]interface{}, len(values))
	for i, v := range values {
		record[schema[i].Name] = valueToJSON(schema[i], v)
	}
	return record
}

// valueToJSON returns the value of a field as it is sent. Dates, times and
// exact numbers, which JSON has no type for, are sent as text.
func valueToJSON(field *bigquery.FieldSchema, v bigquery.Value) interface{} {
	switch v := v.(type) {
	case []bigquery.Value:
		if !field.Repeated {
			return recordToJSON(field.Schema, v)
		}
		element := *field
		element.Repeated = false
		list := make([]interface{}, len(v))
		for i := range v {
			list[i] = valueToJSON(&element, v[i])
		}
		return list
	case civil.Date:
		return v.String()
	case civil.Time:
		return v.String()
	case civil.DateTime:
		return v.String()
	case *big.Rat: // NUMERIC and BIGNUMERIC
		s := bigquery.BigNumericString(v)
		return strings.TrimSuffix(strings.TrimRight(s, "0"), ".")
	case *bigquery.IntervalValue:
		return v.String()
	case *bigquery.RangeValue:
		return map[string]interface{}{
			"start": valueToJSON(field, v.Start),
			"end":   valueToJSON(field, v.End),
		}
	}
	return v
}

func (bq *BigQueryAdapter) Close() error {
	defer utils.StopBlockedProducers(bq.uspClient)()
	bq.conf.ClientOptions.DebugLog("closing")
	bq.cancel() // cancel the context
	bq.wg.Wait()
	bq.client.Close()
	err1 := bq.uspClient.Drain(1 * time.Minute)
	_, err2 := utils.CloseUSP(bq.uspClient, bq.conf.ClientOptions)

	if err1 != nil {
		return err1
	}

	return err2
}
