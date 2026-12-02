package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
)

// connectWithReport connects a USP client, configured the way every adapter
// is (applyLogging), to a stand-in for the cloud that either accepts or
// refuses it. It returns the crash report found in the connection header.
func connectWithReport(t *testing.T, report *uspclient.CrashReport, accept bool) string {
	t.Helper()
	seen := make(chan string, 1)
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		hdr := protocol.ConnectionHeader{}
		if err := conn.ReadJSON(&hdr); err != nil {
			return
		}
		select {
		case seen <- hdr.CrashReport:
		default:
		}
		if !accept {
			conn.WriteJSON(protocol.ControlMessage{Verb: protocol.ControlMessageERROR, Error: "refused"})
			return
		}
		if err := conn.WriteJSON(protocol.ControlMessage{Verb: protocol.ControlMessageREADY}); err != nil {
			return
		}
		for {
			conn.SetReadDeadline(time.Now().Add(time.Minute))
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	old := pendingCrashReport
	pendingCrashReport = report
	defer func() { pendingCrashReport = old }()

	c, err := uspclient.NewClient(context.Background(), applyLogging(uspclient.ClientOptions{
		Identity:     uspclient.Identity{Oid: "11111111-2222-3333-4444-555555555555", InstallationKey: "iid"},
		DestURL:      "ws" + strings.TrimPrefix(srv.URL, "http") + "/usp",
		Hostname:     "host",
		Platform:     "text",
		Architecture: "usp_adapter",
	}))
	if err == nil {
		defer c.Close()
	}
	if accept != (err == nil) {
		t.Fatalf("NewClient(): %v, with accept=%v", err, accept)
	}
	select {
	case text := <-seen:
		return text
	case <-time.After(5 * time.Second):
		t.Fatal("the server never received a connection header")
		return ""
	}
}
