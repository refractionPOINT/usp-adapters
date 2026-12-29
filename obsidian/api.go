package usp_obsidian

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/refractionPOINT/usp-adapters/utils"
)

// eventsQuery is the GraphQL operation the adapter sends. Obsidian disables
// introspection, so the selection set is spelled out explicitly from the
// published schema: every scalar field of Event, plus the useful leaves of its
// nested objects. Fields Obsidian marks as alpha (tenantObject), per-tenant
// connection lists (activeConnections) and nested connections on entities
// (events, intelligence) are deliberately omitted -- they are either unstable
// or would multiply the cost of every page.
//
// Events are ordered by processing time, oldest first, and filtered on
// processedTime: an event that Obsidian ingests late (its datetime is in the
// past) still has a fresh processedTime, so polling on processedTime never
// misses it, while polling on datetime would.
const eventsQuery = `query getEvents($filter: EventFilter, $limit: Limit, $token: ID, $query: String) {
  getEvents(filter: $filter, orderBy: [PROCESSED_TIME_ASCENDING], limit: $limit, token: $token, query: $query) {
    cursor
    hasMoreResults
    results {
      id
      tenantId
      datetime
      processedTime
      api
      rawEventName
      rawEvent
      subService
      status
      isPrivilegedEvent
      eventFrequency
      sessionId
      browserId
      deviceId
      userGroups
      humanReadableDescription { plain tagged }
      obsidianEventName { type description }
      service { name serviceId }
      location {
        city
        country
        subdivision
        postalCode
        geoLocation { latitude longitude }
        geoLocationSource
      }
      ipAddress {
        raw
        asn
        hostname
        isp
        isMobile
        vpnProxyDescription
        vpnProxyNames
        vpnProxyType
        obsidianThreatIntelligence { threatClassifications threatLevel }
        threatIntelligenceProviders { name }
      }
      userAgent {
        raw
        browser { family version }
        device { family version }
        os { family version }
      }
      actors { ...entityFields }
      targets { ...entityFields }
    }
  }
}

fragment entityFields on Entity {
  __typename
  id
  name
  nativeId
  entitySubType
  isDeleted
  tenantId
  services { name serviceId }
}`

// HTTPError represents a non-2xx response from the Obsidian API. It carries the
// status code so callers can classify the error (retry vs. give up) without
// parsing error strings.
type HTTPError struct {
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	body := e.Body
	if len(body) > 512 {
		body = body[:512] + "..."
	}
	return fmt.Sprintf("unexpected status code %d: %s", e.StatusCode, body)
}

// GraphQLError is returned when the response carries GraphQL errors and no
// usable getEvents data. Codes holds each error's extensions.code, when set.
type GraphQLError struct {
	Messages []string
	Codes    []string
}

func (e *GraphQLError) Error() string {
	return fmt.Sprintf("graphql errors: %s", strings.Join(e.Messages, "; "))
}

// hasCode reports whether any error carries one of the given extension codes.
func (e *GraphQLError) hasCode(codes ...string) bool {
	for _, have := range e.Codes {
		for _, want := range codes {
			if strings.EqualFold(have, want) {
				return true
			}
		}
	}
	return false
}

// errRequest marks failures that happened before any response was received
// (DNS, dial, TLS, timeout); they are always worth retrying.
var errRequest = errors.New("failed to execute request")

// isTransientError reports whether an error is worth retrying.
//
// Transient: HTTP 5xx, HTTP 429, network failures, and GraphQL errors whose
// code signals throttling or a server-side fault.
// Permanent: other HTTP 4xx (including auth failures), GraphQL validation or
// auth errors, malformed responses, and context cancellation.
func isTransientError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode >= 500 || httpErr.StatusCode == http.StatusTooManyRequests
	}
	var gqlErr *GraphQLError
	if errors.As(err, &gqlErr) {
		return gqlErr.hasCode("RATE_LIMITED", "TOO_MANY_REQUESTS", "INTERNAL_SERVER_ERROR", "SERVICE_UNAVAILABLE")
	}
	return errors.Is(err, errRequest)
}

// isAuthError reports whether an error means the token was rejected.
func isAuthError(err error) bool {
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == http.StatusUnauthorized || httpErr.StatusCode == http.StatusForbidden
	}
	var gqlErr *GraphQLError
	if errors.As(err, &gqlErr) {
		return gqlErr.hasCode("UNAUTHENTICATED", "FORBIDDEN", "UNAUTHORIZED")
	}
	return false
}

// eventsPage is one page of getEvents results.
type eventsPage struct {
	Events         []utils.Dict
	Cursor         string
	HasMoreResults bool
	// PartialErrors holds GraphQL error messages that accompanied usable data
	// (e.g. one field failed to resolve on one record). The data is kept.
	PartialErrors []string
}

// eventsRequest is the set of variables for one getEvents call.
type eventsRequest struct {
	Since time.Time // inclusive lower bound on processedTime
	Until time.Time // exclusive upper bound on processedTime
	Limit int
	Token string // cursor from the previous page, empty on the first page
	Query string // optional Obsidian DSL filter
}

// ObsidianClient is a thin GraphQL client for the Obsidian API.
type ObsidianClient struct {
	url        string
	token      string
	userAgent  string
	httpClient *http.Client
}

// NewObsidianClient builds a client for the given GraphQL endpoint.
func NewObsidianClient(url, token, userAgent string) *ObsidianClient {
	if userAgent == "" {
		userAgent = DefaultUserAgent
	}
	return &ObsidianClient{
		url:       url,
		token:     token,
		userAgent: userAgent,
		httpClient: &http.Client{
			Timeout: 60 * time.Second,
			Transport: &http.Transport{
				Proxy: http.ProxyFromEnvironment,
				DialContext: (&net.Dialer{
					Timeout: 10 * time.Second,
				}).DialContext,
				TLSHandshakeTimeout: 10 * time.Second,
			},
		},
	}
}

// GetEvents fetches one page of events.
func (c *ObsidianClient) GetEvents(ctx context.Context, r eventsRequest) (*eventsPage, error) {
	variables := map[string]interface{}{
		"filter": map[string]interface{}{
			"processedTime": map[string]interface{}{
				"GTE": r.Since.UTC().Format(time.RFC3339Nano),
				"LT":  r.Until.UTC().Format(time.RFC3339Nano),
			},
		},
		"limit": r.Limit,
	}
	if r.Token != "" {
		variables["token"] = r.Token
	}
	if r.Query != "" {
		variables["query"] = r.Query
	}

	payload, err := json.Marshal(map[string]interface{}{
		"operationName": "getEvents",
		"query":         eventsQuery,
		"variables":     variables,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %v", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: %v", errRequest, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("%w: reading response: %v", errRequest, err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: string(body)}
	}
	return parseEventsResponse(body)
}

// parseEventsResponse decodes a getEvents GraphQL response. Records are decoded
// with UnmarshalCleanJSON so large integers inside rawEvent keep their
// precision.
func parseEventsResponse(body []byte) (*eventsPage, error) {
	root, err := utils.UnmarshalCleanJSON(string(body))
	if err != nil {
		return nil, fmt.Errorf("invalid JSON response: %v", err)
	}

	var gqlErr *GraphQLError
	if raw, ok := root["errors"].([]interface{}); ok && len(raw) != 0 {
		gqlErr = &GraphQLError{}
		for _, e := range raw {
			m, _ := e.(map[string]interface{})
			msg, _ := m["message"].(string)
			if msg == "" {
				msg = "unknown error"
			}
			gqlErr.Messages = append(gqlErr.Messages, msg)
			if ext, ok := m["extensions"].(map[string]interface{}); ok {
				if code, ok := ext["code"].(string); ok {
					gqlErr.Codes = append(gqlErr.Codes, code)
				}
			}
		}
	}

	data, _ := root["data"].(map[string]interface{})
	conn, _ := data["getEvents"].(map[string]interface{})
	if conn == nil {
		if gqlErr != nil {
			return nil, gqlErr
		}
		return nil, errors.New("response has no data.getEvents")
	}

	page := &eventsPage{}
	if gqlErr != nil {
		page.PartialErrors = gqlErr.Messages
	}
	hasMore, ok := conn["hasMoreResults"].(bool)
	if !ok {
		return nil, errors.New("response is missing hasMoreResults")
	}
	page.HasMoreResults = hasMore
	switch cursor := conn["cursor"].(type) {
	case string:
		page.Cursor = cursor
	case json.Number:
		page.Cursor = cursor.String()
	}

	if results, ok := conn["results"].([]interface{}); ok {
		for _, r := range results {
			m, ok := r.(map[string]interface{})
			if !ok || m == nil {
				// A null entry is what GraphQL leaves where a non-null
				// record failed to resolve; it carries nothing to ship.
				continue
			}
			page.Events = append(page.Events, utils.Dict(m))
		}
	}
	return page, nil
}

// Close releases idle connections held by the underlying transport.
func (c *ObsidianClient) Close() {
	c.httpClient.CloseIdleConnections()
}
