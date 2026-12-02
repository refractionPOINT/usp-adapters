package usp_falconcloud

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crowdstrike/gofalcon/falcon/client/event_streams"
)

// fakeFalconCloud is one cloud of the CrowdStrike API: it issues and revokes
// tokens, and lists one stream to requests that carry a token it issued.
type fakeFalconCloud struct {
	*httptest.Server
	region string // sent as X-CS-Region with a token, when not empty

	mu       sync.Mutex
	requests []*http.Request
	revoked  []string
	denyWith string // when not empty, token requests get a 403 with this message
}

func newFakeFalconCloud(t *testing.T, name string, region string) *fakeFalconCloud {
	f := &fakeFalconCloud{region: region}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		f.mu.Lock()
		f.requests = append(f.requests, r)
		denyWith := f.denyWith
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/oauth2/token":
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			if denyWith != "" {
				w.WriteHeader(http.StatusForbidden)
				json.NewEncoder(w).Encode(map[string]any{"errors": []map[string]any{{"code": 403, "message": denyWith}}})
				return
			}
			if f.region != "" {
				w.Header().Set("X-CS-Region", f.region)
			}
			w.WriteHeader(http.StatusCreated)
			json.NewEncoder(w).Encode(map[string]any{"access_token": "token-of-" + name, "token_type": "bearer", "expires_in": 1799})
		case "/oauth2/revoke":
			f.mu.Lock()
			f.revoked = append(f.revoked, r.Form.Get("token"))
			f.mu.Unlock()
			json.NewEncoder(w).Encode(map[string]any{"errors": []any{}})
		case "/sensors/entities/datafeed/v2":
			if r.Header.Get("Authorization") != "Bearer token-of-"+name {
				w.WriteHeader(http.StatusForbidden)
				json.NewEncoder(w).Encode(map[string]any{"errors": []map[string]any{{"code": 403, "message": "bad token"}}})
				return
			}
			w.Header().Set("X-Ratelimit-Remaining", "5999")
			json.NewEncoder(w).Encode(map[string]any{"resources": []map[string]any{{
				"dataFeedURL":                  "https://feed.example.com/sensors/entities/datafeed/v1/0?appId=" + r.URL.Query().Get("appId"),
				"refreshActiveSessionURL":      "https://api.example.com/sensors/entities/datafeed-actions/v1/0",
				"refreshActiveSessionInterval": 1800,
				"sessionToken":                 map[string]any{"token": "session"},
			}}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeFalconCloud) host() string { return strings.TrimPrefix(f.URL, "http://") }

func (f *fakeFalconCloud) paths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var paths []string
	for _, r := range f.requests {
		paths = append(paths, r.Method+" "+r.URL.Path)
	}
	return paths
}

func (f *fakeFalconCloud) request(path string) *http.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.requests {
		if r.URL.Path == path {
			return r
		}
	}
	return nil
}

func listStreams(t *testing.T, api event_streams.ClientService) *event_streams.ListAvailableStreamsOAuth2OK {
	t.Helper()
	format := "json"
	resp, err := api.ListAvailableStreamsOAuth2(&event_streams.ListAvailableStreamsOAuth2Params{AppID: "lcadaptertest", Format: &format, Context: context.Background()})
	if err != nil {
		t.Fatalf("ListAvailableStreamsOAuth2(): %v", err)
	}
	return resp
}

// Credentials of another cloud than the default one: the first token request
// names the cloud, the token it returned is revoked there, and from then on
// only that cloud is used, with the headers the SDK sends.
func TestFalconClientFollowsDiscoveredCloud(t *testing.T) {
	home := newFakeFalconCloud(t, "eu", "")
	us := newFakeFalconCloud(t, "us", "eu-1")
	ep := falconEndpoints{
		discoveryHost: us.host(),
		schemes:       []string{"http"},
		hostOf: func(cloud string) (string, error) {
			if cloud != "eu-1" {
				t.Errorf("asked for the host of cloud %q, want eu-1", cloud)
			}
			return home.host(), nil
		},
	}

	api, err := newFalconEventStreamsAt(context.Background(), "id", "secret", ep)
	if err != nil {
		t.Fatalf("newFalconEventStreamsAt(): %v", err)
	}
	if got := strings.Join(us.paths(), ", "); got != "POST /oauth2/token" {
		t.Errorf("requests to the default cloud: %s", got)
	}
	if r := us.request("/oauth2/token"); r.Form.Get("client_id") != "id" || r.Form.Get("client_secret") != "secret" {
		t.Errorf("the discovery request did not carry the credentials: %v", r.Form)
	}
	if got := strings.Join(home.paths(), ", "); got != "POST /oauth2/revoke" {
		t.Errorf("requests to the discovered cloud before any API call: %s", got)
	}
	if len(home.revoked) != 1 || home.revoked[0] != "token-of-us" {
		t.Errorf("revoked %v, want the token the discovery obtained", home.revoked)
	}
	if user, pass, ok := home.request("/oauth2/revoke").BasicAuth(); !ok || user != "id" || pass != "secret" {
		t.Errorf("the revocation was not authenticated with the credentials")
	}

	resp := listStreams(t, api)
	if len(resp.Payload.Resources) != 1 || *resp.Payload.Resources[0].SessionToken.Token != "session" {
		t.Fatalf("unexpected streams: %+v", resp.Payload)
	}
	if got := strings.Join(home.paths(), ", "); got != "POST /oauth2/revoke, POST /oauth2/token, GET /sensors/entities/datafeed/v2" {
		t.Errorf("requests to the discovered cloud: %s", got)
	}
	if len(us.paths()) != 1 {
		t.Errorf("the default cloud was used after discovery: %v", us.paths())
	}
	r := home.request("/sensors/entities/datafeed/v2")
	if r.URL.Query().Get("appId") != "lcadaptertest" || r.URL.Query().Get("format") != "json" {
		t.Errorf("unexpected query: %s", r.URL.RawQuery)
	}
	for _, h := range []string{"User-Agent", "Crowdstrike-Sdk"} {
		if v := r.Header.Get(h); !strings.HasPrefix(v, "crowdstrike-gofalcon/") {
			t.Errorf("%s = %q, want the SDK's", h, v)
		}
	}
}

// Credentials of the default cloud, which may not name itself: everything
// stays there.
func TestFalconClientStaysOnDefaultCloud(t *testing.T) {
	for _, region := range []string{"", "us-1"} {
		us := newFakeFalconCloud(t, "us", region)
		ep := falconEndpoints{discoveryHost: us.host(), schemes: []string{"http"}, hostOf: func(cloud string) (string, error) {
			host, err := falconCloudHost(cloud)
			if err != nil || host != falconDefaultHost {
				t.Errorf("cloud %q resolved to %q, %v", cloud, host, err)
			}
			return us.host(), nil
		}}
		api, err := newFalconEventStreamsAt(context.Background(), "id", "secret", ep)
		if err != nil {
			t.Fatalf("region %q: %v", region, err)
		}
		listStreams(t, api)
		if got := strings.Join(us.paths(), ", "); got != "POST /oauth2/token, POST /oauth2/revoke, POST /oauth2/token, GET /sensors/entities/datafeed/v2" {
			t.Errorf("region %q: requests: %s", region, got)
		}
	}
}

func TestFalconClientErrors(t *testing.T) {
	ctx := context.Background()
	if _, err := newFalconEventStreams(ctx, "", "secret"); err == nil {
		t.Error("a missing client ID was accepted")
	}
	if _, err := newFalconEventStreams(ctx, "id", ""); err == nil {
		t.Error("a missing client secret was accepted")
	}

	us := newFakeFalconCloud(t, "us", "mars-1")
	ep := falconEndpoints{discoveryHost: us.host(), schemes: []string{"http"}, hostOf: falconCloudHost}
	if _, err := newFalconEventStreamsAt(ctx, "id", "secret", ep); err == nil || !strings.Contains(err.Error(), "could not validate Falcon cloud region 'mars-1'") {
		t.Errorf("an unknown cloud: %v", err)
	}

	for message, want := range map[string]string{
		"access denied, authorization failed": "IP-based allowlisting",
		"access denied, invalid client":       "Client authentication failed",
	} {
		us.mu.Lock()
		us.denyWith = message
		us.mu.Unlock()
		if _, err := newFalconEventStreamsAt(ctx, "id", "secret", ep); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("a 403 saying %q: %v, want an error about %q", message, err, want)
		}
	}
}

func TestFalconCloudHost(t *testing.T) {
	for cloud, want := range map[string]string{
		"":         "api.crowdstrike.com",
		"us-1":     "api.crowdstrike.com",
		"US-2":     "api.us-2.crowdstrike.com",
		" us-3 ":   "api.us-3.crowdstrike.com",
		"eu-1":     "api.eu-1.crowdstrike.com",
		"us-gov-1": "api.laggar.gcw.crowdstrike.com",
		"gov1":     "api.laggar.gcw.crowdstrike.com",
		"us-gov-2": "api.us-gov-2.crowdstrike.mil",
		"gov2":     "api.us-gov-2.crowdstrike.mil",
	} {
		if got, err := falconCloudHost(cloud); err != nil || got != want {
			t.Errorf("falconCloudHost(%q) = %q, %v; want %q", cloud, got, err, want)
		}
	}
	if _, err := falconCloudHost("moon-1"); err == nil {
		t.Error("an unknown cloud was accepted")
	}
}

// Close to the rate limit, requests wait. The decision is checked on its own
// so that the test does not depend on how fast the machine is.
func TestFalconRoundTripperDelay(t *testing.T) {
	rt := &falconRoundTripper{}
	for remaining, want := range map[int64]time.Duration{
		-1:   0,
		5999: 0,
		11:   0,
		10:   200 * time.Millisecond,
		8:    200 * time.Millisecond,
		6:    200 * time.Millisecond,
		5:    500 * time.Millisecond,
		3:    500 * time.Millisecond,
		0:    500 * time.Millisecond,
	} {
		rt.remaining.Store(remaining)
		if got := rt.delay(); got != want {
			t.Errorf("delay with %d requests left = %v, want %v", remaining, got, want)
		}
	}
}

// The round tripper records what the API says is left, waits accordingly
// before the next request, and does not send a request whose context ends
// while it waits.
func TestFalconRoundTripperSlowsNearRateLimit(t *testing.T) {
	sent := 0
	rt := &falconRoundTripper{next: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		sent++
		if req.Header.Get("Content-Type") != "application/json" {
			t.Errorf("no content type on a request without a body")
		}
		resp := httptest.NewRecorder()
		resp.Header().Set("X-Ratelimit-Remaining", "3")
		return resp.Result(), nil
	})}
	rt.remaining.Store(-1)
	do := func(ctx context.Context) (time.Duration, error) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://api.example.com/x", nil)
		start := time.Now()
		_, err := rt.RoundTrip(req)
		return time.Since(start), err
	}

	if _, err := do(context.Background()); err != nil {
		t.Fatalf("first request: %v", err)
	}
	if got := rt.remaining.Load(); got != 3 {
		t.Fatalf("remaining = %d after a response saying 3", got)
	}
	if d, err := do(context.Background()); err != nil || d < 500*time.Millisecond {
		t.Fatalf("request with 3 left: %v after %v, want a 500ms wait", err, d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	before := sent
	if _, err := do(ctx); err == nil || sent != before {
		t.Fatalf("a cancelled request was sent: %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// Importing the SDK's falcon or client package, even for one type, links
// every service of the CrowdStrike API into the adapter (see api_client.go).
// This is what keeps a hundred megabytes out of the binary.
func TestAdapterDoesNotLinkTheWholeSDK(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").CombinedOutput()
	if err != nil {
		t.Skipf("go list: %v\n%s", err, out)
	}
	const sdk = "github.com/crowdstrike/gofalcon/falcon"
	allowed := map[string]bool{
		sdk + "/client/event_streams":    true,
		sdk + "/client/oauth2":           true,
		sdk + "/models":                  true,
		sdk + "/models/streaming_models": true,
		// A few helpers the models use.
		"github.com/crowdstrike/gofalcon/pkg/falcon_util": true,
	}
	for _, pkg := range strings.Fields(string(out)) {
		if strings.HasPrefix(pkg, "github.com/crowdstrike/gofalcon") && !allowed[pkg] {
			t.Errorf("the adapter depends on %s", pkg)
		}
	}
}
