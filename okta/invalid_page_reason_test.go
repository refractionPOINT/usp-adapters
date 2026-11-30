package usp_okta

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/refractionPOINT/usp-adapters/internal/vendorerr"
	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/require"
)

// Every invalid page names its reason, both as a bounded counter reason and in
// the error text the customer sees, so a page that never loads can be told
// apart: a wrong address, a refused redirect, or a next link we refuse.
func TestOktaInvalidPageNamesItsReason(t *testing.T) {
	defer vendorerr.SetBodyTimeoutsForTest(10*time.Second, 10*time.Second)()
	type reply func(w http.ResponseWriter, r *http.Request)
	cases := []struct {
		name   string
		reply  reply
		reason utils.LookbackReason
		want   []string
		absent []string
	}{
		{"redirect same host", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "https://"+r.Host+logsURL)
			w.WriteHeader(http.StatusMovedPermanently)
		}, utils.LookbackReasonRedirectSameHost, []string{"redirect to https://127.0.0.1:", "(same host) refused", "HTTP 301"}, nil},
		{"redirect same host same scheme", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "/login/default?fromURI=x")
			w.WriteHeader(http.StatusFound)
		}, utils.LookbackReasonRedirectSameHost, []string{"redirect to another page on the same host refused", "HTTP 302"}, []string{"fromURI"}},
		{"redirect other host", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "https://Other.example.com/login?token=abc123")
			w.WriteHeader(http.StatusFound)
		}, utils.LookbackReasonRedirectOtherHost, []string{"redirect to another host, https://Other.example.com, refused", "HTTP 302"}, []string{"abc123", "/login"}},
		{"redirect without target", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusTemporaryRedirect)
		}, utils.LookbackReasonHTTPOther, []string{"redirect without a usable target refused", "HTTP 307"}, nil},
		{"bad request", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"errorCode":"E0000031"}`)
		}, utils.LookbackReasonHTTP400, []string{"HTTP 400", "E0000031"}, nil},
		{"not found", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}, utils.LookbackReasonHTTP404, []string{"HTTP 404", "Okta organization address"}, nil},
		{"method not allowed", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusMethodNotAllowed)
		}, utils.LookbackReasonHTTPOther, []string{"HTTP 405"}, nil},
		{"html page", func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `<html>sign in</html>`)
		}, utils.LookbackReasonNotLogPage, []string{"response is not a log page", "sign in"}, nil},
		{"null page", func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `null`)
		}, utils.LookbackReasonNotLogPage, []string{"response is not a log page"}, nil},
		{"no next link", func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `[]`)
		}, utils.LookbackReasonNextMissing, []string{`no single valid rel="next" link`}, nil},
		{"next link on another host", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Link", `<http://elsewhere.example.com/api/v1/logs?after=1>; rel="next"`)
			fmt.Fprint(w, `[]`)
		}, utils.LookbackReasonNextOtherHost, []string{"next link names host elsewhere.example.com, not the configured host 127.0.0.1:"}, nil},
		{"next link on another path", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Link", fmt.Sprintf(`<http://%s/api/v1/other?after=1>; rel="next"`, r.Host))
			fmt.Fprint(w, `[]`)
		}, utils.LookbackReasonNextRejected, []string{"next link was rejected as a continuation"}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(tc.reply))
			defer server.Close()
			a := directAdapter(t, server.URL)
			_, err := a.requestPage(context.Background(), server.URL+logsURL)
			require.ErrorIs(t, err, errInvalidPage)
			require.Equal(t, tc.reason, pageReason(err))
			for _, s := range tc.want {
				require.Contains(t, err.Error(), s)
			}
			for _, s := range tc.absent {
				require.NotContains(t, err.Error(), s)
			}
			require.NotContains(t, err.Error(), a.conf.ApiKey)
		})
	}
}

// Next links that spell the configured host differently (case, a trailing dot,
// the scheme's default port) are the same origin and must be followed; any
// other host or port is still refused, since it would receive the API token.
func TestOktaContinuationHostSpelling(t *testing.T) {
	cases := []struct {
		configured, next string
		reason           utils.LookbackReason
	}{
		{"https://acme.okta.com", "https://acme.okta.com:443/api/v1/logs?after=1", utils.LookbackReasonNone},
		{"https://acme.okta.com:443", "https://acme.okta.com/api/v1/logs?after=1", utils.LookbackReasonNone},
		{"https://acme.okta.com/", "https://ACME.Okta.com./api/v1/logs?after=1", utils.LookbackReasonNone},
		{"https://acme.okta.com.", "https://acme.okta.com/api/v1/logs?after=1", utils.LookbackReasonNone},
		{"http://acme.okta.com:80", "http://acme.okta.com/api/v1/logs?after=1", utils.LookbackReasonNone},
		{"https://acme.okta.com", "https://acme.okta.com:8443/api/v1/logs?after=1", utils.LookbackReasonNextOtherHost},
		{"https://acme.okta.com", "https://acme.okta.com:80/api/v1/logs?after=1", utils.LookbackReasonNextOtherHost},
		{"https://acme.okta.com", "https://acme.okta.com.evil.example/api/v1/logs?after=1", utils.LookbackReasonNextOtherHost},
		{"https://acme.okta.com", "https://acme.okta.com../api/v1/logs?after=1", utils.LookbackReasonNextOtherHost},
		{"https://acme.okta.com", "https://acme-admin.okta.com/api/v1/logs?after=1", utils.LookbackReasonNextOtherHost},
		{"https://acme.okta.com", "http://acme.okta.com/api/v1/logs?after=1", utils.LookbackReasonNextRejected},
		{"https://acme.okta.com", "http://evil.example/api/v1/logs?after=1", utils.LookbackReasonNextOtherHost},
		{"https://acme.okta.com", "https://acme.o\u212Ata.com/api/v1/logs?after=1", utils.LookbackReasonNextOtherHost},
		{"https://acme.okta.com", "https://user@acme.okta.com/api/v1/logs?after=1", utils.LookbackReasonNextRejected},
		{"https://acme.okta.com", "https://acme.okta.com/api/v1/logs?after=1&token=x", utils.LookbackReasonNextRejected},
	}
	for _, tc := range cases {
		endpoint, err := oktaEndpoint(tc.configured)
		require.NoError(t, err, tc.configured)
		a := &OktaAdapter{endpoint: endpoint}
		err = a.validateContinuation(tc.next)
		if tc.reason == utils.LookbackReasonNone {
			require.NoError(t, err, "%s -> %s", tc.configured, tc.next)
			continue
		}
		require.ErrorIs(t, err, errInvalidPage, "%s -> %s", tc.configured, tc.next)
		require.Equal(t, tc.reason, pageReason(err), "%s -> %s", tc.configured, tc.next)
	}
}

// A next link that spells the configured host with upper case, a trailing dot
// and the default port is followed end to end. The transport dials the test
// server for any name, so the configured host can be a real-looking one.
func TestOktaFollowsNextLinkWithOtherHostSpelling(t *testing.T) {
	var mu sync.Mutex
	var served []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		served = append(served, r.URL.RawQuery)
		mu.Unlock()
		if r.URL.Query().Get("after") == "" {
			w.Header().Set("Link", `<http://ACME.Okta.com.:80/api/v1/logs?after=2>; rel="next"`)
			fmt.Fprintf(w, `[{"uuid":"one","published":%q}]`, time.Now().UTC().Format(time.RFC3339Nano))
			return
		}
		w.Header().Set("Link", `<http://acme.okta.com/api/v1/logs?after=2>; rel="next"`)
		fmt.Fprint(w, `[]`)
	}))
	defer server.Close()
	a, g := localHarness(t, "http://acme.okta.com", &ackSink{})
	addr := server.Listener.Addr().String()
	a.httpClient.Transport = &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}}
	stop := runCollector(t, a, g)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, q := range served {
			if q == "after=2" {
				return true
			}
		}
		return false
	}, 5*time.Second, 5*time.Millisecond)
	stop()
}

// The hosted counter receives the reason with every invalid-page failure, and
// the customer's error report names the redirect target.
func TestOktaInvalidPageReasonReachesCounterAndReport(t *testing.T) {
	defer vendorerr.SetBodyTimeoutsForTest(10*time.Second, 10*time.Second)()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://"+r.Host+logsURL)
		w.WriteHeader(http.StatusMovedPermanently)
	}))
	defer server.Close()
	var mu sync.Mutex
	var seen []utils.LookbackObservation
	a, _ := localHarness(t, server.URL, &ackSink{})
	a.failureLimit = 50 * time.Millisecond
	a.conf.Lookback = &utils.LookbackConfig{Window: time.Hour, Namespace: "record", Observer: func(o utils.LookbackObservation) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, o)
	}}
	var reports reportLog
	a.conf.ClientOptions.OnError = reports.add
	stop := runCollector(t, a, newOktaGeneration(1, a.initialPosition()))
	require.Eventually(t, func() bool { return len(reports.all()) >= 1 }, 10*time.Second, 5*time.Millisecond)
	stop()
	require.Contains(t, reports.all()[0], "redirect to https://"+strings.TrimPrefix(server.URL, "http://")+" (same host) refused")
	mu.Lock()
	defer mu.Unlock()
	failures := 0
	for _, o := range seen {
		if o.Failures == 0 {
			continue
		}
		failures++
		require.Equal(t, utils.LookbackFailureInvalidPage, o.Failure)
		require.Equal(t, utils.LookbackReasonRedirectSameHost, o.Reason)
	}
	require.NotZero(t, failures)
}

// The redirect text never suggests an http address: following that advice on an
// https adapter would send the API token in clear text.
func TestOktaRedirectAdviceNeverDowngrades(t *testing.T) {
	cases := []struct {
		configured, location string
		reason               utils.LookbackReason
		want, absent         string
	}{
		{"https://acme.okta.com", "http://acme.okta.com/api/v1/logs", utils.LookbackReasonRedirectSameHost, "redirect to http://acme.okta.com (same host) refused", "set the adapter URL to http"},
		{"https://acme.okta.com", "http://other.example.com/", utils.LookbackReasonRedirectOtherHost, "redirect to another host, http://other.example.com, refused", "set the adapter URL to http"},
		{"http://acme.okta.com", "https://acme.okta.com/api/v1/logs", utils.LookbackReasonRedirectSameHost, "set the adapter URL to https://acme.okta.com", ""},
		{"https://acme.okta.com", "https://login.evil.example/api/v1/logs", utils.LookbackReasonRedirectOtherHost, "redirect to another host, https://login.evil.example, refused; redirects are never followed, set the adapter URL to the Okta organization address", "set the adapter URL to https://login"},
		{"https://acme.okta.com.", "https://acme.okta.com/api/v1/logs", utils.LookbackReasonRedirectSameHost, "set the adapter URL to https://acme.okta.com", ""},
		{"https://acme.okta.com", "https://acme.okta.com:443/api/v1/logs", utils.LookbackReasonRedirectSameHost, "redirect to another page on the same host refused", "set the adapter URL to https"},
	}
	for _, tc := range cases {
		endpoint, err := oktaEndpoint(tc.configured)
		require.NoError(t, err)
		a := &OktaAdapter{endpoint: endpoint}
		req, _ := http.NewRequest(http.MethodGet, endpoint.String(), nil)
		resp := &http.Response{StatusCode: http.StatusMovedPermanently, Header: http.Header{"Location": {tc.location}}, Request: req}
		reason, text := a.redirectDetail(resp)
		require.Equal(t, tc.reason, reason, tc.location)
		require.Contains(t, text, tc.want)
		if tc.absent != "" {
			require.NotContains(t, text, tc.absent)
		}
	}
}
