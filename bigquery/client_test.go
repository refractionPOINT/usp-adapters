//go:build windows || darwin || linux || solaris || netbsd || openbsd || freebsd

package usp_bigquery

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/refractionPOINT/usp-adapters/internal/lookbacktest"
)

func validConfig() BigQueryConfig {
	return BigQueryConfig{
		ProjectId:       "billing-project",
		BigQueryProject: "data-project",
		DatasetName:     "security",
		TableName:       "events",
		SqlQuery:        "SELECT * FROM `data-project.security.events`",
		QueryInterval:   "5m",
	}
}

func TestBigQueryConfigValidate(t *testing.T) {
	require.NoError(t, func() *BigQueryConfig { c := validConfig(); return &c }().Validate())

	cases := map[string]func(*BigQueryConfig){
		"missing project_id":       func(c *BigQueryConfig) { c.ProjectId = "" },
		"missing bigquery_project": func(c *BigQueryConfig) { c.BigQueryProject = "" },
		"missing dataset_name":     func(c *BigQueryConfig) { c.DatasetName = "" },
		"missing table_name":       func(c *BigQueryConfig) { c.TableName = "" },
		"missing sql_query":        func(c *BigQueryConfig) { c.SqlQuery = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			mutate(&c)
			require.Error(t, c.Validate())
		})
	}
}

// The interval between two runs is checked when the config is saved. Only a
// one-time load, which has no second run, may leave it out.
func TestBigQueryConfigValidateQueryInterval(t *testing.T) {
	cases := []struct {
		interval  string
		isOneTime bool
		wantErr   string
	}{
		{"15m", false, ""},
		{"1h30m", false, ""},
		{"", false, "missing query_interval"},
		{"15", false, "invalid query_interval"},
		{"15 minutes", false, "invalid query_interval"},
		{"0s", false, "query_interval must be longer than 0"},
		{"-5m", false, "query_interval must be longer than 0"},
		{"", true, ""},
		{"0s", true, ""},
		{"1h", true, ""},
		{"soon", true, "invalid query_interval"},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%q one-time=%v", tc.interval, tc.isOneTime), func(t *testing.T) {
			c := validConfig()
			c.QueryInterval = tc.interval
			c.IsOneTimeLoad = tc.isOneTime
			err := c.Validate()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// A malformed query_interval is rejected at start-up. The client is built
// without credentials and the USP client is a sink, so nothing leaves the
// process.
func TestNewBigQueryAdapterRejectsBadInterval(t *testing.T) {
	for interval, wantErr := range map[string]string{
		"":             "missing query_interval",
		"five minutes": "invalid query_interval",
		"0s":           "query_interval must be longer than 0",
	} {
		c := validConfig()
		c.QueryInterval = interval
		c.ServiceAccountCreds = "-"
		c.ClientOptions = uspclient.ClientOptions{
			Identity:     uspclient.Identity{Oid: "11111111-1111-1111-1111-111111111111", InstallationKey: "test"},
			Platform:     "json",
			TestSinkMode: true,
			DebugLog:     func(string) {},
			OnWarning:    func(string) {},
			OnError:      func(error) {},
		}
		a, stopped, err := NewBigQueryAdapter(context.Background(), c)
		require.Error(t, err, "query_interval %q", interval)
		require.Contains(t, err.Error(), wantErr)
		require.Nil(t, a)
		require.Nil(t, stopped)
	}
}

// fakeBigQuery is a minimal BigQuery REST API: jobs.query (the client's fast
// path) and jobs.getQueryResults.
type fakeBigQuery struct {
	querySchema []field // jobs.query result schema
	rows        [][]any // jobs.query rows, as BigQuery's cells: see cell
	queryStatus int     // non-zero: jobs.query fails with this code

	mu         sync.Mutex
	queries    []map[string]interface{}
	unexpected []string
}

// field is one column of a schema, or one field of a RECORD.
type field struct {
	Name             string            `json:"name"`
	Type             string            `json:"type"`
	Mode             string            `json:"mode,omitempty"`
	Fields           []field           `json:"fields,omitempty"`
	RangeElementType map[string]string `json:"rangeElementType,omitempty"`
}

// The value of a RECORD and of a REPEATED column.
type (
	record   []any
	repeated []any
)

// cell encodes a value the way the REST API returns it.
func cell(v any) map[string]any {
	switch v := v.(type) {
	case record:
		return map[string]any{"v": map[string]any{"f": cells(v)}}
	case repeated:
		return map[string]any{"v": cells(v)}
	}
	return map[string]any{"v": v}
}

func cells(values []any) []any {
	out := []any{}
	for _, v := range values {
		out = append(out, cell(v))
	}
	return out
}

func (f *fakeBigQuery) serve(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/bigquery/v2/")
	parts := strings.Split(path, "/")
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodPost && len(parts) == 3 && parts[0] == "projects" && parts[2] == "queries":
		body := map[string]interface{}{}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.queries = append(f.queries, body)
		f.mu.Unlock()
		if f.queryStatus != 0 {
			writeError(w, f.queryStatus, "invalidQuery", "Syntax error")
			return
		}
		resp := map[string]interface{}{
			"kind":         "bigquery#queryResponse",
			"jobComplete":  true,
			"jobReference": map[string]string{"projectId": parts[1], "jobId": "job-1", "location": "US"},
			"schema":       map[string]interface{}{"fields": f.querySchema},
			"totalRows":    strconv.Itoa(len(f.rows)),
		}
		if len(f.rows) > 0 {
			rows := []interface{}{}
			for _, row := range f.rows {
				rows = append(rows, map[string]interface{}{"f": cells(row)})
			}
			resp["rows"] = rows
		}
		_ = json.NewEncoder(w).Encode(resp)
	case r.Method == http.MethodGet && len(parts) == 4 && parts[0] == "projects" && parts[2] == "queries":
		// getQueryResults for a result with no cached rows.
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"kind":         "bigquery#getQueryResultsResponse",
			"jobComplete":  true,
			"jobReference": map[string]string{"projectId": parts[1], "jobId": parts[3], "location": "US"},
			"schema":       map[string]interface{}{"fields": f.querySchema},
			"totalRows":    "0",
		})
	default:
		f.mu.Lock()
		f.unexpected = append(f.unexpected, r.Method+" "+r.URL.Path)
		f.mu.Unlock()
		writeError(w, http.StatusNotFound, "notFound", "unexpected request")
	}
}

func writeError(w http.ResponseWriter, code int, reason, msg string) {
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"error": map[string]interface{}{
			"code":    code,
			"message": msg,
			"errors":  []map[string]string{{"reason": reason, "message": msg}},
		},
	})
}

var eventsSchema = []field{
	{Name: "id", Type: "INTEGER"},
	{Name: "user", Type: "STRING"},
	{Name: "allowed", Type: "BOOLEAN"},
	{Name: "score", Type: "FLOAT"},
}

// newTestAdapter wires a BigQueryAdapter to the fake BigQuery API and to a
// real USP client connected to a fake LimaCharlie endpoint.
func newTestAdapter(t *testing.T, f *fakeBigQuery) (*BigQueryAdapter, <-chan *protocol.DataMessage) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)

	conf := validConfig()
	conf.ClientOptions = uspclient.ClientOptions{
		DebugLog:  func(string) {},
		OnWarning: func(string) {},
		OnError:   func(error) {},
	}
	client, err := bigquery.NewClient(context.Background(), conf.ProjectId,
		option.WithEndpoint(srv.URL+"/bigquery/v2/"),
		option.WithoutAuthentication())
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })

	usp, received := lookbacktest.Client(t, nil)
	return &BigQueryAdapter{conf: conf, client: client, uspClient: usp}, received
}

func receiveN(t *testing.T, received <-chan *protocol.DataMessage, n int) []*protocol.DataMessage {
	t.Helper()
	out := []*protocol.DataMessage{}
	for i := 0; i < n; i++ {
		out = append(out, lookbacktest.Receive(t, received))
	}
	return out
}

func assertNoMore(t *testing.T, received <-chan *protocol.DataMessage) {
	t.Helper()
	select {
	case m := <-received:
		t.Fatalf("unexpected extra message: %+v", m)
	case <-time.After(300 * time.Millisecond):
	}
}

func payloadJSON(t *testing.T, m *protocol.DataMessage) string {
	t.Helper()
	b, err := json.Marshal(m.JsonPayload)
	require.NoError(t, err)
	return string(b)
}

// Each result row is shipped as one JSON event keyed by column name, with
// BigQuery's types decoded, and stamped with the time it was read.
func TestLookupAndSendShipsRows(t *testing.T) {
	f := &fakeBigQuery{
		querySchema: eventsSchema,
		rows: [][]any{
			{"1", "alice", "true", "0.5"},
			{"2", "bob", "false", "1.25"},
		},
	}
	a, received := newTestAdapter(t, f)

	before := uint64(time.Now().UnixMilli())
	require.NoError(t, a.lookupAndSend(context.Background()))

	msgs := receiveN(t, received, 2)
	assertNoMore(t, received)
	require.JSONEq(t, `{"id":1,"user":"alice","allowed":true,"score":0.5}`, payloadJSON(t, msgs[0]))
	require.JSONEq(t, `{"id":2,"user":"bob","allowed":false,"score":1.25}`, payloadJSON(t, msgs[1]))
	for _, m := range msgs {
		require.Empty(t, m.TextPayload)
		require.GreaterOrEqual(t, m.TimestampMs, before)
		require.LessOrEqual(t, m.TimestampMs, uint64(time.Now().UnixMilli()))
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	require.Empty(t, f.unexpected)
	require.Len(t, f.queries, 1)
	require.Equal(t, a.conf.SqlQuery, f.queries[0]["query"])
	require.Equal(t, false, f.queries[0]["useLegacySql"])
}

// The columns are named as in the result of the query, which selects, renames
// and reorders those of the table. Fields of a RECORD keep their names too.
func TestLookupAndSendNamesColumnsAfterTheResult(t *testing.T) {
	f := &fakeBigQuery{
		querySchema: []field{
			{Name: "score", Type: "FLOAT"},
			{Name: "who", Type: "STRING"},
			{Name: "source", Type: "RECORD", Fields: []field{
				{Name: "ip", Type: "STRING"},
				{Name: "geo", Type: "RECORD", Fields: []field{{Name: "country", Type: "STRING"}}},
			}},
			{Name: "tags", Type: "STRING", Mode: "REPEATED"},
			{Name: "ports", Type: "RECORD", Mode: "REPEATED", Fields: []field{
				{Name: "number", Type: "INTEGER"},
				{Name: "seen", Type: "DATE", Mode: "REPEATED"},
			}},
			{Name: "no_record", Type: "RECORD", Fields: []field{{Name: "ip", Type: "STRING"}}},
			{Name: "f0_", Type: "INTEGER"},
		},
		rows: [][]any{{
			"0.5", "alice",
			record{"192.0.2.1", record{"CA"}},
			repeated{"a", "b"},
			repeated{record{"22", repeated{"2026-12-24", "2026-12-25"}}, record{"443", repeated{}}},
			nil,
			"7",
		}},
	}
	a, received := newTestAdapter(t, f)

	require.NoError(t, a.lookupAndSend(context.Background()))
	require.JSONEq(t, `{
		"score": 0.5,
		"who": "alice",
		"source": {"ip": "192.0.2.1", "geo": {"country": "CA"}},
		"tags": ["a", "b"],
		"ports": [{"number": 22, "seen": ["2026-12-24", "2026-12-25"]}, {"number": 443, "seen": []}],
		"no_record": null,
		"f0_": 7
	}`, payloadJSON(t, receiveN(t, received, 1)[0]))
	assertNoMore(t, received)
}

// Dates, times and exact numbers are sent as text that can be read.
func TestLookupAndSendColumnTypes(t *testing.T) {
	cases := []struct {
		column field
		value  any
		want   string
	}{
		{field{Type: "DATE"}, "2026-12-25", `"2026-12-25"`},
		{field{Type: "TIME"}, "10:20:30.5", `"10:20:30.500000000"`},
		{field{Type: "DATETIME"}, "2026-12-25T10:20:30", `"2026-12-25T10:20:30"`},
		{field{Type: "NUMERIC"}, "12.5", `"12.5"`},
		{field{Type: "NUMERIC"}, "-1200", `"-1200"`},
		{field{Type: "NUMERIC"}, "0", `"0"`},
		{field{Type: "NUMERIC"}, "0.000000001", `"0.000000001"`},
		{field{Type: "BIGNUMERIC"}, "99999999999999999999999999999.00000000000000000000000000000000000001",
			`"99999999999999999999999999999.00000000000000000000000000000000000001"`},
		{field{Type: "INTERVAL"}, "1-2 3 4:5:6", `"1-2 3 4:5:6"`},
		{field{Type: "RANGE", RangeElementType: map[string]string{"type": "DATE"}}, "[2026-12-24, 2026-12-25)",
			`{"start":"2026-12-24","end":"2026-12-25"}`},
		{field{Type: "RANGE", RangeElementType: map[string]string{"type": "DATE"}}, "[2026-12-24, UNBOUNDED)",
			`{"start":"2026-12-24","end":null}`},
		{field{Type: "DATE"}, nil, `null`},
		{field{Type: "NUMERIC"}, nil, `null`},
	}
	f := &fakeBigQuery{}
	row, want := []any{}, []string{}
	for i, tc := range cases {
		tc.column.Name = fmt.Sprintf("c%02d_%s", i, tc.column.Type)
		f.querySchema = append(f.querySchema, tc.column)
		row = append(row, tc.value)
		want = append(want, fmt.Sprintf("%q:%s", tc.column.Name, tc.want))
	}
	f.rows = [][]any{row}
	a, received := newTestAdapter(t, f)

	require.NoError(t, a.lookupAndSend(context.Background()))
	require.JSONEq(t, "{"+strings.Join(want, ",")+"}", payloadJSON(t, receiveN(t, received, 1)[0]))
}

func TestLookupAndSendNoRows(t *testing.T) {
	f := &fakeBigQuery{querySchema: eventsSchema}
	a, received := newTestAdapter(t, f)

	require.NoError(t, a.lookupAndSend(context.Background()))
	assertNoMore(t, received)
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Empty(t, f.unexpected)
}

// A failed query is returned (the adapter reports it and stops) and nothing
// is shipped.
func TestLookupAndSendQueryError(t *testing.T) {
	f := &fakeBigQuery{querySchema: eventsSchema, queryStatus: http.StatusBadRequest}
	a, received := newTestAdapter(t, f)

	err := a.lookupAndSend(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "Syntax error")
	assertNoMore(t, received)
}
