//go:build windows || darwin || linux || solaris || netbsd || openbsd || freebsd

package usp_bigquery

import (
	"context"
	"encoding/json"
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

// A malformed query_interval is rejected at start-up. The client is built
// without credentials and the USP client is a sink, so nothing leaves the
// process.
func TestNewBigQueryAdapterRejectsBadInterval(t *testing.T) {
	for _, interval := range []string{"", "five minutes"} {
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
		require.Contains(t, err.Error(), "invalid query interval")
		require.Nil(t, a)
		require.Nil(t, stopped)
	}
}

// fakeBigQuery is a minimal BigQuery REST API: jobs.query (the client's fast
// path), jobs.getQueryResults and tables.get.
type fakeBigQuery struct {
	tableSchema []map[string]string // tables.get schema
	querySchema []map[string]string // jobs.query result schema
	rows        [][]string          // jobs.query rows, as BigQuery's string cells
	queryStatus int                 // non-zero: jobs.query fails with this code
	tableStatus int                 // non-zero: tables.get fails with this code

	mu         sync.Mutex
	queries    []map[string]interface{}
	tableGets  []string
	unexpected []string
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
				cells := []interface{}{}
				for _, v := range row {
					cells = append(cells, map[string]string{"v": v})
				}
				rows = append(rows, map[string]interface{}{"f": cells})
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
	case r.Method == http.MethodGet && len(parts) == 6 && parts[0] == "projects" && parts[2] == "datasets" && parts[4] == "tables":
		f.mu.Lock()
		f.tableGets = append(f.tableGets, strings.Join([]string{parts[1], parts[3], parts[5]}, "."))
		f.mu.Unlock()
		if f.tableStatus != 0 {
			writeError(w, f.tableStatus, "notFound", "Not found: Table")
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"kind":             "bigquery#table",
			"tableReference":   map[string]string{"projectId": parts[1], "datasetId": parts[3], "tableId": parts[5]},
			"schema":           map[string]interface{}{"fields": f.tableSchema},
			"type":             "TABLE",
			"creationTime":     "1700000000000",
			"lastModifiedTime": "1700000000000",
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

var eventsSchema = []map[string]string{
	{"name": "id", "type": "INTEGER"},
	{"name": "user", "type": "STRING"},
	{"name": "allowed", "type": "BOOLEAN"},
	{"name": "score", "type": "FLOAT"},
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
		tableSchema: eventsSchema,
		querySchema: eventsSchema,
		rows: [][]string{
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
	// Column names come from the configured table, which may live in another
	// project than the one the query is billed to.
	require.Equal(t, []string{"data-project.security.events"}, f.tableGets)
}

func TestLookupAndSendNoRows(t *testing.T) {
	f := &fakeBigQuery{tableSchema: eventsSchema, querySchema: eventsSchema}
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
	f := &fakeBigQuery{tableSchema: eventsSchema, querySchema: eventsSchema, queryStatus: http.StatusBadRequest}
	a, received := newTestAdapter(t, f)

	err := a.lookupAndSend(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "Syntax error")
	assertNoMore(t, received)
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Empty(t, f.tableGets, "no table lookup after a failed query")
}

func TestLookupAndSendTableMetadataError(t *testing.T) {
	f := &fakeBigQuery{
		tableSchema: eventsSchema,
		querySchema: eventsSchema,
		rows:        [][]string{{"1", "alice", "true", "0.5"}},
		tableStatus: http.StatusNotFound,
	}
	a, received := newTestAdapter(t, f)

	err := a.lookupAndSend(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "Not found")
	assertNoMore(t, received)
}
