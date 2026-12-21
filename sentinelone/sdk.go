package usp_sentinelone

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// HTTPError represents an HTTP error with status code for proper error handling.
// This allows callers to inspect the status code directly without parsing error strings.
type HTTPError struct {
	StatusCode int
	URL        string
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("unexpected status code %d for %q: %s", e.StatusCode, e.URL, e.Body)
}

// SentinelOneClient represents a SentinelOne API SentinelOneClient
type SentinelOneClient struct {
	baseURL               string
	apiToken              string
	httpSentinelOneClient *http.Client
}

// NewSentinelOneClient creates a new SentinelOne API SentinelOneClient
func NewSentinelOneClient(baseURL, apiToken string) *SentinelOneClient {
	return &SentinelOneClient{
		baseURL:               strings.TrimRight(baseURL, "/"),
		apiToken:              apiToken,
		httpSentinelOneClient: &http.Client{Timeout: 30 * time.Second},
	}
}

// SentinelOnePagination is the envelope the Management API nests page state
// under: {"pagination": {"totalItems": N, "nextCursor": "..."}, "data": [...]}.
type SentinelOnePagination struct {
	TotalItems int     `json:"totalItems"`
	NextCursor *string `json:"nextCursor"`
}

// SentinelOnePagedData represents pagination information
type SentinelOnePagedData struct {
	Data       []map[string]interface{} `json:"data"`
	TotalItems int                      `json:"totalItems"`
	NextCursor *string                  `json:"nextCursor"`
	Pagination *SentinelOnePagination   `json:"pagination"`
}

// NextPageCursor returns the cursor for the next page, or "" on the last
// page. The live Management API nests the cursor under "pagination"; the
// top-level "nextCursor" is kept as a fallback for older/other response
// shapes.
func (d *SentinelOnePagedData) NextPageCursor() string {
	if d.Pagination != nil && d.Pagination.NextCursor != nil {
		return *d.Pagination.NextCursor
	}
	if d.NextCursor != nil {
		return *d.NextCursor
	}
	return ""
}

// readResponse returns the body of a 200 response and an *HTTPError for any other
// status. The status alone decides how an HTTPError is handled, so it carries
// whatever could be read of its body. A 200 that breaks off is a network
// failure, which isTransientError recognizes by its text.
func readResponse(resp *http.Response, u string) ([]byte, error) {
	body, err := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, &HTTPError{StatusCode: resp.StatusCode, URL: u, Body: string(body)}
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read response %q: %v", u, err)
	}
	return body, nil
}

// GetFromAPI retrieves data from the API based on the provided options
func (c *SentinelOneClient) GetFromAPI(ctx context.Context, endpoint string, opts url.Values) (*SentinelOnePagedData, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("%s%s", c.baseURL, endpoint), nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request %q: %v", req.URL.String(), err)
	}

	// Add query parameters
	req.URL.RawQuery = opts.Encode()

	// Add authentication
	req.Header.Set("Authorization", "Bearer "+c.apiToken)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpSentinelOneClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute request %q: %v", req.URL.String(), err)
	}
	defer resp.Body.Close()

	body, err := readResponse(resp, req.URL.String())
	if err != nil {
		return nil, err
	}

	var result SentinelOnePagedData
	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode response %q: %v", req.URL.String(), err)
	}

	return &result, nil
}

// GraphQLError is a GraphQL "errors" array returned, with HTTP 200, without
// the data the query asked for. It covers both a rejected query and one that
// failed while executing; the adapter retries it like a transient error.
type GraphQLError struct {
	URL      string
	Messages []string
}

func (e *GraphQLError) Error() string {
	return fmt.Sprintf("graphql errors from %q: %s", e.URL, strings.Join(e.Messages, "; "))
}

// graphQLErrorEntry is one element of a GraphQL response's "errors" array.
type graphQLErrorEntry struct {
	Message string `json:"message"`
}

// UnifiedAlertsPageInfo is the Relay-style page state of an alerts connection.
type UnifiedAlertsPageInfo struct {
	HasNextPage bool    `json:"hasNextPage"`
	EndCursor   *string `json:"endCursor"`
}

// UnifiedAlertsEdge is one alert of an alerts connection page.
type UnifiedAlertsEdge struct {
	Cursor string                 `json:"cursor"`
	Node   map[string]interface{} `json:"node"`
}

// UnifiedAlertsPage is the "alerts" connection of a Unified Alert Management
// GraphQL response: {"data": {"alerts": {"totalCount", "pageInfo", "edges"}}}.
type UnifiedAlertsPage struct {
	TotalCount int                   `json:"totalCount"`
	PageInfo   UnifiedAlertsPageInfo `json:"pageInfo"`
	Edges      []UnifiedAlertsEdge   `json:"edges"`

	// Warnings holds the messages of a GraphQL "errors" array returned next to
	// the alerts (a partial result: some nested field failed to resolve).
	Warnings []string `json:"-"`
}

type unifiedAlertsResponse struct {
	Data *struct {
		Alerts *UnifiedAlertsPage `json:"alerts"`
	} `json:"data"`
	Errors []graphQLErrorEntry `json:"errors"`
}

// GraphQLRequest is the JSON body of a GraphQL POST.
type GraphQLRequest struct {
	OperationName string                 `json:"operationName,omitempty"`
	Query         string                 `json:"query"`
	Variables     map[string]interface{} `json:"variables,omitempty"`
}

// PostUnifiedAlertsQuery POSTs an alerts query to the Unified Alert
// Management GraphQL endpoint and returns the alerts connection page.
// A non-200 status is an *HTTPError (so 429/5xx stay retryable and other 4xx
// stay permanent, as for the REST endpoints); a 200 whose body carries GraphQL
// errors and no alerts is a *GraphQLError.
func (c *SentinelOneClient) PostUnifiedAlertsQuery(ctx context.Context, endpoint string, body GraphQLRequest) (*UnifiedAlertsPage, error) {
	u := fmt.Sprintf("%s%s", c.baseURL, endpoint)
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("failed to encode request %q: %v", u, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("failed to create request %q: %v", u, err)
	}
	req.Header.Set("Authorization", "Bearer "+c.apiToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpSentinelOneClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute request %q: %v", u, err)
	}
	defer resp.Body.Close()

	respBody, err := readResponse(resp, u)
	if err != nil {
		return nil, err
	}

	var result unifiedAlertsResponse
	if err := json.NewDecoder(bytes.NewReader(respBody)).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode response %q: %v", u, err)
	}
	messages := make([]string, 0, len(result.Errors))
	for _, e := range result.Errors {
		messages = append(messages, e.Message)
	}
	if result.Data == nil || result.Data.Alerts == nil {
		if len(messages) == 0 {
			messages = append(messages, "response has no data.alerts")
		}
		return nil, &GraphQLError{URL: u, Messages: messages}
	}
	page := result.Data.Alerts
	page.Warnings = messages
	return page, nil
}
