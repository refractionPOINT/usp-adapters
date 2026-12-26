package usp_imap

import (
	"bytes"
	"context"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emersion/go-imap"
	"github.com/emersion/go-imap/backend/memory"
	"github.com/emersion/go-imap/client"
	"github.com/emersion/go-imap/server"
	"github.com/gorilla/websocket"
	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// The memory backend's mailbox holds this message (UID 6) for user
// "username"/"password".
const defaultMessage = "From: contact@example.org\r\n" +
	"To: contact@example.org\r\n" +
	"Subject: A little message, just for you\r\n" +
	"Date: Wed, 11 May 2016 14:31:59 +0000\r\n" +
	"Message-ID: <0000000@localhost/>\r\n" +
	"Content-Type: text/plain\r\n" +
	"\r\n" +
	"Hi there :)"

func rawMessage(subject, body string) string {
	return "From: alerts@example.com\r\n" +
		"To: soc@example.com\r\n" +
		"Subject: " + subject + "\r\n" +
		"Date: Sun, 20 Dec 2026 10:00:00 +0000\r\n" +
		"Message-ID: <" + strings.ReplaceAll(subject, " ", "-") + "@example.com>\r\n" +
		"Content-Type: text/plain\r\n" +
		"\r\n" +
		body
}

// startIMAPServer runs an in-memory IMAP server on loopback (plain text, so
// the adapter connects with is_insecure).
func startIMAPServer(t *testing.T) (string, *memory.Backend) {
	t.Helper()
	be := memory.New()
	s := server.New(be)
	s.AllowInsecureAuth = true
	s.ErrorLog = log.New(io.Discard, "", 0)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go s.Serve(l)
	t.Cleanup(func() { s.Close() })
	return l.Addr().String(), be
}

// addMessage stores a message directly in the backend. Only call it before
// the adapter connects: the memory backend has no locking.
func addMessage(t *testing.T, be *memory.Backend, raw string) {
	t.Helper()
	u, err := be.Login(nil, "username", "password")
	require.NoError(t, err)
	mbox, err := u.GetMailbox("INBOX")
	require.NoError(t, err)
	require.NoError(t, mbox.CreateMessage(nil, time.Now(), bytes.NewBufferString(raw)))
}

// appendMessage delivers a message the way a mail server would while the
// adapter is running: over IMAP, on its own connection.
func appendMessage(t *testing.T, addr, raw string) {
	t.Helper()
	c, err := client.Dial(addr)
	require.NoError(t, err)
	defer c.Logout()
	require.NoError(t, c.Login("username", "password"))
	require.NoError(t, c.Append("INBOX", nil, time.Now(), bytes.NewBufferString(raw)))
}

// fakeUSP is a LimaCharlie USP endpoint that records every data message and
// acknowledges each one, so the real USP client connects, ships and drains.
func fakeUSP(t *testing.T) (uspclient.ClientOptions, <-chan *protocol.DataMessage) {
	t.Helper()
	received := make(chan *protocol.DataMessage, 128)
	stopped := make(chan struct{})
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		socket, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer socket.Close()
		if socket.ReadJSON(&protocol.ConnectionHeader{}) != nil ||
			socket.WriteJSON(protocol.ControlMessage{Verb: protocol.ControlMessageREADY}) != nil ||
			socket.WriteJSON(protocol.ControlMessage{Verb: protocol.ControlMessageFLOW, WindowSize: 1024}) != nil {
			return
		}
		for {
			_, raw, err := socket.ReadMessage()
			if err != nil {
				return
			}
			m := &protocol.DataMessage{}
			if msgpack.Unmarshal(raw, m) != nil {
				return
			}
			select {
			case received <- m:
			case <-stopped:
				return
			}
			if socket.WriteJSON(protocol.ControlMessage{Verb: protocol.ControlMessageACK, SeqNum: m.SeqNum}) != nil {
				return
			}
		}
	}))
	t.Cleanup(func() { close(stopped); srv.Close() })
	// The adapter's goroutine can outlive the test by a poll interval, so the
	// callbacks must not touch t.
	return uspclient.ClientOptions{
		Identity:     uspclient.Identity{Oid: "11111111-1111-1111-1111-111111111111", InstallationKey: "test-installation-key"},
		DestURL:      "ws" + strings.TrimPrefix(srv.URL, "http"),
		Hostname:     "imap-test",
		Platform:     "email",
		Architecture: "usp_adapter",
		DebugLog:     func(string) {},
		OnWarning:    func(string) {},
		OnError:      func(error) {},
	}, received
}

func receive(t *testing.T, received <-chan *protocol.DataMessage, within time.Duration) *protocol.DataMessage {
	t.Helper()
	select {
	case m := <-received:
		return m
	case <-time.After(within):
		t.Fatal("no message shipped")
		return nil
	}
}

func assertNothingShipped(t *testing.T, received <-chan *protocol.DataMessage, wait time.Duration) {
	t.Helper()
	select {
	case m := <-received:
		t.Fatalf("unexpected message shipped: %q", m.TextPayload)
	case <-time.After(wait):
	}
}

// closeAdapter closes the adapter and waits for its polling goroutine, which
// may be in its 10 s sleep, so it does not outlive the test.
func closeAdapter(t *testing.T, a *IMAPAdapter, stopped chan struct{}) {
	t.Helper()
	_ = a.Close()
	select {
	case <-stopped:
	case <-time.After(30 * time.Second):
		t.Fatal("adapter did not stop after Close")
	}
}

func TestImapConfigValidate(t *testing.T) {
	opts, _ := fakeUSP(t)
	valid := func() ImapConfig {
		return ImapConfig{ClientOptions: opts, Server: "imap.example.com:993", UserName: "soc@example.com", Password: "secret"}
	}
	c := valid()
	require.NoError(t, c.Validate())

	cases := map[string]func(*ImapConfig){
		"missing server":   func(c *ImapConfig) { c.Server = "" },
		"missing username": func(c *ImapConfig) { c.UserName = "" },
		"missing password": func(c *ImapConfig) { c.Password = "" },
		"missing oid":      func(c *ImapConfig) { c.ClientOptions.Identity.Oid = "" },
		"missing platform": func(c *ImapConfig) { c.ClientOptions.Platform = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := valid()
			mutate(&c)
			require.Error(t, c.Validate())
		})
	}
}

// With from_zero the adapter ships every message in the mailbox, oldest UID
// first, each as the raw RFC 822 message text.
func TestImapAdapterFromZeroShipsWholeMailbox(t *testing.T) {
	t.Parallel()
	addr, be := startIMAPServer(t)
	second := rawMessage("second message", "Body of the second message.")
	addMessage(t, be, second)
	opts, received := fakeUSP(t)

	before := uint64(time.Now().UnixMilli())
	a, stopped, err := NewImapAdapter(context.Background(), ImapConfig{
		ClientOptions: opts,
		Server:        addr,
		UserName:      "username",
		Password:      "password",
		IsInsecure:    true,
		FromZero:      true,
	})
	require.NoError(t, err)
	require.Equal(t, "INBOX", a.conf.InboxName, "inbox defaults to INBOX")

	first := receive(t, received, 10*time.Second)
	require.Equal(t, defaultMessage, first.TextPayload)
	require.Nil(t, first.JsonPayload)
	require.GreaterOrEqual(t, first.TimestampMs, before)
	next := receive(t, received, 10*time.Second)
	require.Equal(t, second, next.TextPayload)
	assertNothingShipped(t, received, 500*time.Millisecond)

	closeAdapter(t, a, stopped)
}

type fakeUploader struct {
	mu       sync.Mutex
	uploaded map[string]string // name -> content
}

func (u *fakeUploader) UploadArtifact(data io.Reader, size int64, hint string, source string, artifactId string, originalPath string, nDaysRetention int, ingestionKey string) error {
	content, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.uploaded[originalPath] = string(content)
	return nil
}

// max_body_size limits, in bytes, the attachments uploaded as artifacts. The
// message is always sent whole.
func TestMaxBodySize(t *testing.T) {
	attachment := func(name string, size int) string {
		return "--sep\r\n" +
			"Content-Type: application/octet-stream\r\n" +
			"Content-Disposition: attachment; filename=\"" + name + "\"\r\n" +
			"\r\n" +
			strings.Repeat("a", size) + "\r\n"
	}
	raw := "From: alerts@example.com\r\n" +
		"Subject: report\r\n" +
		"Content-Type: multipart/mixed; boundary=sep\r\n" +
		"\r\n" +
		"--sep\r\nContent-Type: text/plain\r\n\r\nSee the attachments.\r\n" +
		attachment("small.bin", 100) +
		attachment("big.bin", 101) +
		"--sep--\r\n"

	cases := []struct {
		name         string
		maxBodySize  int
		ingestKey    string
		wantUploaded []string
		wantWarnings int
	}{
		{"no limit", 0, "key", []string{"big.bin", "small.bin"}, 0},
		{"one attachment over the limit", 100, "key", []string{"small.bin"}, 1},
		{"a limit of one byte", 1, "key", nil, 2},
		{"a limit without artifacts", 1, "", nil, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var warnings []string
			uploader := &fakeUploader{uploaded: map[string]string{}}
			a := &IMAPAdapter{
				conf: ImapConfig{
					ClientOptions: uspclient.ClientOptions{
						DebugLog:  func(string) {},
						OnWarning: func(msg string) { warnings = append(warnings, msg) },
						OnError:   func(err error) { t.Error(err) },
					},
					IncludeAttachments:  true,
					AttachmentIngestKey: tc.ingestKey,
					MaxBodySize:         tc.maxBodySize,
				},
				artifactUploader: uploader,
			}

			msg, err := a.messageToJSON(&imap.Message{
				Uid:  7,
				Body: map[*imap.BodySectionName]imap.Literal{{}: bytes.NewBufferString(raw)},
			})
			require.NoError(t, err)
			a.wgArtifacts.Wait()

			require.Equal(t, raw, msg.TextPayload)
			require.Len(t, warnings, tc.wantWarnings)
			var uploaded []string
			for name := range uploader.uploaded {
				uploaded = append(uploaded, name)
			}
			require.ElementsMatch(t, tc.wantUploaded, uploaded)
		})
	}
}

// After the initial pass the adapter keeps polling (every 10 s) and ships
// only mail that arrived since, never re-shipping what it already sent.
func TestImapAdapterShipsNewMail(t *testing.T) {
	t.Parallel()
	addr, _ := startIMAPServer(t)
	opts, received := fakeUSP(t)

	a, stopped, err := NewImapAdapter(context.Background(), ImapConfig{
		ClientOptions: opts,
		Server:        addr,
		UserName:      "username",
		Password:      "password",
		InboxName:     "INBOX",
		IsInsecure:    true,
		FromZero:      true,
	})
	require.NoError(t, err)

	require.Equal(t, defaultMessage, receive(t, received, 10*time.Second).TextPayload)
	assertNothingShipped(t, received, 500*time.Millisecond)

	fresh := rawMessage("new alert", "Something happened.")
	appendMessage(t, addr, fresh)

	m := receive(t, received, 25*time.Second)
	require.Equal(t, fresh, m.TextPayload)
	assertNothingShipped(t, received, 500*time.Millisecond)

	closeAdapter(t, a, stopped)
}

func TestNewImapAdapterErrors(t *testing.T) {
	addr, _ := startIMAPServer(t)
	opts, _ := fakeUSP(t)

	// A port with nothing listening.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedAddr := l.Addr().String()
	l.Close()

	cases := map[string]ImapConfig{
		"wrong password":  {Server: addr, UserName: "username", Password: "wrong", IsInsecure: true},
		"unknown mailbox": {Server: addr, UserName: "username", Password: "password", InboxName: "Missing", IsInsecure: true},
		"no server":       {Server: closedAddr, UserName: "username", Password: "password", IsInsecure: true},
	}
	for name, conf := range cases {
		t.Run(name, func(t *testing.T) {
			conf.ClientOptions = opts
			a, stopped, err := NewImapAdapter(context.Background(), conf)
			require.Error(t, err)
			require.Nil(t, a)
			require.Nil(t, stopped)
		})
	}
}
