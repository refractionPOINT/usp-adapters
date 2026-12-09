package usp_obsidian

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// check_connection.sh promises to test a token exactly the way the adapter uses
// it, so its copy of the getEvents query must match eventsQuery.
func TestCheckConnectionScriptQueryMatchesAdapter(t *testing.T) {
	b, err := os.ReadFile("check_connection.sh")
	require.NoError(t, err)
	script := string(b)

	const open = "<<'GRAPHQL' || true\n"
	start := strings.Index(script, open)
	require.GreaterOrEqual(t, start, 0, "query heredoc not found in check_connection.sh")
	rest := script[start+len(open):]
	end := strings.Index(rest, "\nGRAPHQL\n")
	require.GreaterOrEqual(t, end, 0, "query heredoc terminator not found")

	require.Equal(t, eventsQuery, rest[:end],
		"check_connection.sh's query differs from eventsQuery in api.go; copy it across")
}

// Obsidian's front end filters on User-Agent, so the script must send the
// adapter's one or it can pass a token the adapter then gets 403 for.
func TestCheckConnectionScriptUserAgentMatchesAdapter(t *testing.T) {
	b, err := os.ReadFile("check_connection.sh")
	require.NoError(t, err)
	require.Contains(t, string(b), "\nUSER_AGENT=\""+DefaultUserAgent+"\"\n")
	require.Contains(t, string(b), `-A "$USER_AGENT"`)
}

// The client must not fall back to Go's default User-Agent, which the real API
// rejects; the mock enforces the same rule.
func TestClientSendsUserAgent(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("User-Agent")
		w.Write([]byte(`{"data":{"getEvents":{"cursor":null,"hasMoreResults":false,"results":[]}}}`))
	}))
	defer srv.Close()

	_, err := NewObsidianClient(srv.URL, "t", "").GetEvents(context.Background(), eventsRequest{Since: time.Now().Add(-time.Minute), Until: time.Now(), Limit: 1})
	require.NoError(t, err)
	require.Equal(t, DefaultUserAgent, got)

	_, err = NewObsidianClient(srv.URL, "t", "custom/2").GetEvents(context.Background(), eventsRequest{Since: time.Now().Add(-time.Minute), Until: time.Now(), Limit: 1})
	require.NoError(t, err)
	require.Equal(t, "custom/2", got)
}
