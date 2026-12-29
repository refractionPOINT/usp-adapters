package usp_obsidian

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

// This file holds the test doubles: an in-memory USP sink and a mock of the
// Obsidian GraphQL API that reproduces how getEvents behaves -- bearer auth,
// the processedTime filter, PROCESSED_TIME_ASCENDING ordering, the opaque
// `token`/`cursor` + `hasMoreResults` pagination and the 1000-result ceiling
// on non-bulk exports.

// --- in-memory USP sink -----------------------------------------------------

type captureSink struct {
	mu       sync.Mutex
	messages []*protocol.DataMessage
}

func (s *captureSink) Ship(m *protocol.DataMessage, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = append(s.messages, m)
	return nil
}

func (s *captureSink) Drain(time.Duration) error               { return nil }
func (s *captureSink) Close() ([]*protocol.DataMessage, error) { return nil, nil }

func (s *captureSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.messages)
}

func (s *captureSink) snapshot() []*protocol.DataMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*protocol.DataMessage, len(s.messages))
	copy(out, s.messages)
	return out
}

// --- mock Obsidian GraphQL API ----------------------------------------------

// exportCeiling mirrors the schema: without `bulk`, getEvents exports at most
// 1000 results. The mock rejects any page reaching past it, so a test fails if
// the adapter ever relies on paging deeper.
const exportCeiling = 1000

type mockRequest struct {
	Since, Until time.Time
	Limit        int
	Offset       int
	Query        string
}

type mockObsidian struct {
	mu     sync.Mutex
	token  string
	events []utils.Dict // any order; served sorted by processedTime

	// authMode selects how a bad token is rejected: "http" (401) or
	// "graphql" (200 with an UNAUTHENTICATED error and null data).
	authMode string

	// failNext makes the next n requests fail with failStatus.
	failNext   int
	failStatus int

	// enrichRereads serves any event already served once with an updated
	// actor entitySubType, under the same id and processedTime, the way
	// Obsidian enriches entities after first serving an event.
	enrichRereads bool
	served        map[string]int

	requests []mockRequest
}

func newMockObsidian(token string) *mockObsidian {
	return &mockObsidian{token: token, authMode: "http"}
}

func (m *mockObsidian) add(events ...utils.Dict) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, events...)
}

func (m *mockObsidian) requestLog() []mockRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]mockRequest(nil), m.requests...)
}

func (m *mockObsidian) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()

		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// The real front end answers Go's default User-Agent with a bare 403
		// before it looks at the token.
		if strings.HasPrefix(r.Header.Get("User-Agent"), "Go-http-client") {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"message":"Forbidden"}`))
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+m.token {
			if m.authMode == "graphql" {
				writeJSON(w, map[string]interface{}{
					"data": map[string]interface{}{"getEvents": nil},
					"errors": []interface{}{map[string]interface{}{
						"message":    "Unauthorized",
						"path":       []interface{}{"getEvents"},
						"extensions": map[string]interface{}{"code": "UNAUTHENTICATED"},
					}},
				})
				return
			}
			http.Error(w, `{"message":"Unauthorized"}`, http.StatusUnauthorized)
			return
		}
		if m.failNext > 0 {
			m.failNext--
			http.Error(w, "upstream unavailable", m.failStatus)
			return
		}

		var body struct {
			OperationName string                 `json:"operationName"`
			Query         string                 `json:"query"`
			Variables     map[string]interface{} `json:"variables"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		if !strings.Contains(body.Query, "getEvents(") ||
			!strings.Contains(body.Query, "orderBy: [PROCESSED_TIME_ASCENDING]") {
			t.Errorf("unexpected query: %s", body.Query)
		}

		req, err := parseMockVariables(body.Variables)
		if err != nil {
			writeJSON(w, map[string]interface{}{
				"data":   nil,
				"errors": []interface{}{map[string]interface{}{"message": err.Error(), "extensions": map[string]interface{}{"code": "BAD_USER_INPUT"}}},
			})
			return
		}
		m.requests = append(m.requests, req)

		if req.Offset+req.Limit > exportCeiling {
			writeJSON(w, map[string]interface{}{
				"data": map[string]interface{}{"getEvents": nil},
				"errors": []interface{}{map[string]interface{}{
					"message": "Result window is too large; use bulk to export more than 1000 results",
					"path":    []interface{}{"getEvents"},
				}},
			})
			return
		}

		var matching []utils.Dict
		for _, ev := range m.events {
			pt, _ := time.Parse(time.RFC3339Nano, ev["processedTime"].(string))
			if pt.Before(req.Since) || !pt.Before(req.Until) {
				continue
			}
			if req.Query != "" && !matchesDSL(ev, req.Query) {
				continue
			}
			matching = append(matching, ev)
		}
		sort.SliceStable(matching, func(i, j int) bool {
			a, _ := time.Parse(time.RFC3339Nano, matching[i]["processedTime"].(string))
			b, _ := time.Parse(time.RFC3339Nano, matching[j]["processedTime"].(string))
			return a.Before(b)
		})

		start := req.Offset
		if start > len(matching) {
			start = len(matching)
		}
		end := start + req.Limit
		if end > len(matching) {
			end = len(matching)
		}
		results := make([]interface{}, 0, end-start)
		if m.served == nil {
			m.served = map[string]int{}
		}
		for _, ev := range matching[start:end] {
			id, _ := ev["id"].(string)
			if m.enrichRereads && m.served[id] > 0 {
				ev = enriched(ev)
			}
			m.served[id]++
			results = append(results, ev)
		}
		hasMore := end < len(matching)
		var cursor interface{}
		if hasMore {
			cursor = strconv.Itoa(end)
		}
		writeJSON(w, map[string]interface{}{
			"data": map[string]interface{}{
				"getEvents": map[string]interface{}{
					"cursor":         cursor,
					"hasMoreResults": hasMore,
					"results":        results,
				},
			},
		})
	}
}

// parseMockVariables validates the variables the way the schema types them.
func parseMockVariables(v map[string]interface{}) (mockRequest, error) {
	var req mockRequest
	filter, ok := v["filter"].(map[string]interface{})
	if !ok {
		return req, fmt.Errorf("filter is required by this mock")
	}
	pt, ok := filter["processedTime"].(map[string]interface{})
	if !ok {
		return req, fmt.Errorf("filter.processedTime is required by this mock")
	}
	var err error
	if req.Since, err = time.Parse(time.RFC3339Nano, fmt.Sprint(pt["GTE"])); err != nil {
		return req, fmt.Errorf("invalid DateTime GTE: %v", err)
	}
	if req.Until, err = time.Parse(time.RFC3339Nano, fmt.Sprint(pt["LT"])); err != nil {
		return req, fmt.Errorf("invalid DateTime LT: %v", err)
	}
	limit, ok := v["limit"].(float64)
	if !ok || limit < 1 || limit > 1000 {
		return req, fmt.Errorf("limit must be between 1 and 1000")
	}
	req.Limit = int(limit)
	if tok, ok := v["token"]; ok {
		s, ok := tok.(string)
		if !ok {
			return req, fmt.Errorf("token must be an ID string")
		}
		if req.Offset, err = strconv.Atoi(s); err != nil {
			return req, fmt.Errorf("invalid token")
		}
	}
	if q, ok := v["query"].(string); ok {
		req.Query = q
	}
	return req, nil
}

// matchesDSL supports the one DSL shape the tests use: service.name: "X".
func matchesDSL(ev utils.Dict, q string) bool {
	const prefix = `service.name: "`
	if !strings.HasPrefix(q, prefix) || !strings.HasSuffix(q, `"`) {
		return false
	}
	want := strings.TrimSuffix(strings.TrimPrefix(q, prefix), `"`)
	return ev.FindOneString("service/name") == want
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// --- fixtures ---------------------------------------------------------------

// realisticEvent builds an event shaped like the Event type in Obsidian's
// schema, selected with the adapter's query: nested actor/target entities,
// location, ip intelligence, user agent and an untyped rawEvent with a large
// integer that must survive the round trip.
func realisticEvent(id string, datetime, processed time.Time) utils.Dict {
	return utils.Dict{
		"id":            id,
		"tenantId":      "tenant-0001",
		"datetime":      datetime.UTC().Format("2006-01-02T15:04:05.000Z"),
		"processedTime": processed.UTC().Format("2006-01-02T15:04:05.000Z"),
		"api":           "LoginHistory",
		"rawEventName":  "Login",
		"rawEvent": map[string]interface{}{
			"EventType":  "Login",
			"LoginType":  "Remote Access 2.0",
			"Status":     "Success",
			"RequestId":  json.Number("9007199254740993"),
			"SourceIp":   "203.0.113.24",
			"Attributes": []interface{}{"mfa", "sso"},
		},
		"subService":        nil,
		"status":            "SUCCESS",
		"isPrivilegedEvent": false,
		"eventFrequency":    "COMMON",
		"sessionId":         "sess-" + id,
		"browserId":         nil,
		"deviceId":          nil,
		"userGroups":        []interface{}{},
		"humanReadableDescription": map[string]interface{}{
			"plain":  "Jane Doe logged in to Salesforce",
			"tagged": "<actor>Jane Doe</actor> logged in to <service>Salesforce</service>",
		},
		"obsidianEventName": map[string]interface{}{"type": "AUTHENTICATE", "description": "Authenticate"},
		"service":           map[string]interface{}{"name": "Salesforce", "serviceId": "salesforce"},
		"location": map[string]interface{}{
			"city":              "Rapid City",
			"country":           "US",
			"subdivision":       "SD",
			"postalCode":        "57701",
			"geoLocation":       map[string]interface{}{"latitude": 44.08, "longitude": -103.23},
			"geoLocationSource": "GEOIP",
		},
		"ipAddress": map[string]interface{}{
			"raw":                         "203.0.113.24",
			"asn":                         "AS64500",
			"hostname":                    nil,
			"isp":                         "Example ISP",
			"isMobile":                    false,
			"vpnProxyDescription":         nil,
			"vpnProxyNames":               nil,
			"vpnProxyType":                nil,
			"obsidianThreatIntelligence":  map[string]interface{}{"threatClassifications": []interface{}{}, "threatLevel": nil},
			"threatIntelligenceProviders": []interface{}{},
		},
		"userAgent": map[string]interface{}{
			"raw":     "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
			"browser": map[string]interface{}{"family": "Chrome", "version": "131.0"},
			"device":  map[string]interface{}{"family": "Mac", "version": nil},
			"os":      map[string]interface{}{"family": "Mac OS X", "version": "10.15.7"},
		},
		"actors": []interface{}{map[string]interface{}{
			"__typename":    "User",
			"id":            "user-1",
			"name":          "Jane Doe",
			"nativeId":      "005xx000001Sv6A",
			"entitySubType": "salesforce.User",
			"isDeleted":     false,
			"tenantId":      "tenant-0001",
			"services":      []interface{}{map[string]interface{}{"name": "Salesforce", "serviceId": "salesforce"}},
		}},
		"targets": []interface{}{},
	}
}

// withService returns a copy of ev attributed to a different service.
// enriched returns a copy of ev whose first actor has a more specific
// entitySubType.
func enriched(ev utils.Dict) utils.Dict {
	out := utils.Dict{}
	for k, v := range ev {
		out[k] = v
	}
	actor := map[string]interface{}{}
	for k, v := range ev["actors"].([]interface{})[0].(map[string]interface{}) {
		actor[k] = v
	}
	actor["entitySubType"] = "salesforce.StandardUser"
	out["actors"] = []interface{}{actor}
	return out
}

func withService(ev utils.Dict, name string) utils.Dict {
	ev["service"] = map[string]interface{}{"name": name, "serviceId": strings.ToLower(name)}
	return ev
}

// testClientOptions are ClientOptions for an adapter built over a captureSink.
func testClientOptions(t *testing.T) uspclient.ClientOptions {
	t.Helper()
	return uspclient.ClientOptions{
		Identity: uspclient.Identity{
			Oid:             "11111111-1111-1111-1111-111111111111",
			InstallationKey: "test-installation-key",
		},
		Platform:     "json",
		TestSinkMode: true,
		DebugLog:     func(msg string) { t.Logf("DBG: %s", msg) },
		OnWarning:    func(msg string) { t.Logf("WRN: %s", msg) },
		OnError:      func(err error) { t.Errorf("unexpected OnError: %v", err) },
	}
}
