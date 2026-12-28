package usp_sentinelone

import (
	"fmt"
	"strings"
	"time"

	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

const (
	// unifiedAlertsEndpoint is the Unified Alert Management (UAM) GraphQL
	// endpoint third-party integrations read alerts from.
	unifiedAlertsEndpoint  = "/web/api/v2.1/unifiedalerts/graphql"
	unifiedAlertsEventType = "unified_alerts"
	unifiedAlertsPageSize  = 1000
	// unifiedAlertsTimeField is the alert field both the window filter and the
	// sort use. createdAt is when the alert was created in UAM, so it only
	// moves forward as alerts arrive, unlike detectedAt (when the source
	// product detected it), which can be far in the past for a late alert.
	unifiedAlertsTimeField = "createdAt"
	// defaultUnifiedAlertsDelay keeps each window this far behind the current
	// time so alerts that are still being indexed are not skipped.
	defaultUnifiedAlertsDelay = 5 * time.Minute
	// unifiedAlertsFirstWindow is how far back the first poll reaches when no
	// start_time is configured, mirroring the REST feeds' first poll.
	unifiedAlertsFirstWindow = 15 * time.Second
)

// unifiedAlertsNodeFields is the alert selection set. Every field is one that
// production UAM integrations select on live consoles; requesting a field a
// console does not know fails the whole query, so nothing speculative is
// listed here.
const unifiedAlertsNodeFields = `
        id
        externalId
        name
        description
        severity
        status
        result
        analystVerdict
        classification
        confidenceLevel
        attackSurfaces
        dataSources
        createdAt
        updatedAt
        detectedAt
        firstSeenAt
        lastSeenAt
        noteExists
        storylineId
        ticketId
        detectionSource { product vendor }
        analytics { category name typeValue uid }
        assignee { userId email fullName }
        assets {
          id
          name
          agentUuid
          agentVersion
          assetTypeClassifier
          category
          subcategory
          connectivityToConsole
          lastLoggedInUser
          osType
          osVersion
          pendingReboot
          policy
        }
        detectionTime {
          attacker { host ip }
          scope { accountId accountName groupName siteName }
          targetUser { domain emailAddress name }
        }
        process {
          cmdLine
          parentName
          file { certSubject md5 name path sha1 sha256 }
        }
        realTime {
          scope {
            account { id name }
            group { id name }
            site { id name }
          }
        }`

const unifiedAlertsOperationName = "GetUnifiedAlerts"

// unifiedAlertsQuery returns the alerts query document. The scope argument is
// only declared when the adapter is scoped, so an unscoped adapter sends the
// same minimal query shape every UAM integration uses.
func unifiedAlertsQuery(scoped bool) string {
	scopeVar, scopeArg := "", ""
	if scoped {
		scopeVar, scopeArg = ", $scope: ScopeSelectorInput", ", scope: $scope"
	}
	return "query " + unifiedAlertsOperationName + "($first: Int, $after: String, $filters: [FilterInput!], $sort: SortInput" + scopeVar + ") {\n" +
		"  alerts(first: $first, after: $after, filters: $filters, sort: $sort" + scopeArg + ") {\n" +
		"    totalCount\n" +
		"    pageInfo { hasNextPage endCursor }\n" +
		"    edges {\n" +
		"      cursor\n" +
		"      node {" + unifiedAlertsNodeFields + "\n" +
		"      }\n" +
		"    }\n" +
		"  }\n" +
		"}"
}

// unifiedAlertsScope maps the site_ids/account_ids scoping onto the UAM
// ScopeSelectorInput. It takes a single scope type, so when both are set the
// narrower site scope wins (sites live inside accounts).
func (a *SentinelOneAdapter) unifiedAlertsScope() map[string]interface{} {
	if a.conf.SiteIDs != "" {
		return map[string]interface{}{"scopeIds": strings.Split(a.conf.SiteIDs, ","), "scopeType": "SITE"}
	}
	if a.conf.AccountIDs != "" {
		return map[string]interface{}{"scopeIds": strings.Split(a.conf.AccountIDs, ","), "scopeType": "ACCOUNT"}
	}
	return nil
}

// unifiedAlertsRequest builds the GraphQL request for one page of the window
// [startMs, endMs] (both inclusive, epoch milliseconds).
func (a *SentinelOneAdapter) unifiedAlertsRequest(product string, startMs, endMs int64, after string) GraphQLRequest {
	filters := []interface{}{
		map[string]interface{}{
			"fieldId": unifiedAlertsTimeField,
			"dateTimeRange": map[string]interface{}{
				"start":          startMs,
				"startInclusive": true,
				"end":            endMs,
				"endInclusive":   true,
			},
		},
	}
	if product != "" {
		filters = append(filters, map[string]interface{}{
			"fieldId":     "detectionProduct",
			"stringEqual": map[string]interface{}{"value": product},
		})
	}
	vars := map[string]interface{}{
		"first":   unifiedAlertsPageSize,
		"filters": filters,
		"sort":    map[string]interface{}{"by": unifiedAlertsTimeField, "order": "ASC"},
	}
	if after != "" {
		vars["after"] = after
	}
	scope := a.unifiedAlertsScope()
	if scope != nil {
		vars["scope"] = scope
	}
	return GraphQLRequest{
		OperationName: unifiedAlertsOperationName,
		Query:         unifiedAlertsQuery(scope != nil),
		Variables:     vars,
	}
}

// fetchUnifiedAlerts polls UAM in consecutive, non-overlapping createdAt
// windows [start, now - delay] and ships every alert once. A window is only
// advanced past once all of its pages were shipped; a page that keeps failing
// with transient errors is retried with the same window and cursor on the
// next interval, so nothing is skipped or shipped twice.
func (a *SentinelOneAdapter) fetchUnifiedAlerts(product string) {
	defer a.wgSenders.Done()
	defer a.conf.ClientOptions.DebugLog(fmt.Sprintf("fetching of unified alerts exiting (product=%q)", product))

	delay := a.conf.UnifiedAlertsDelay
	var startMs int64
	if a.conf.StartTime != "" {
		// Validated by Validate(); a launch path that skipped it falls back
		// to the default first window.
		if t, err := time.Parse(s1TimeFormat, a.conf.StartTime); err == nil {
			startMs = t.UnixMilli()
		}
	}

	// A window in progress: its end and the cursor of its next page. Both
	// survive a failed page so the retry resumes exactly where it stopped.
	var endMs int64
	cursor := ""

	answered := false
	isInitialRead := true
	a.conf.Lookback.Observe(utils.LookbackObservation{Starts: 1})
	isFirstRun := true
	for isFirstRun || !a.doStop.WaitFor(a.conf.TimeBetweenRequests) {
		isFirstRun = false
		if cursor == "" {
			endMs = time.Now().Add(-delay).UnixMilli()
		}
		if startMs == 0 {
			startMs = a.firstStart(time.UnixMilli(endMs), unifiedAlertsFirstWindow).UnixMilli()
		}
		if startMs > endMs {
			// start_time in the future, or the clock went back.
			continue
		}

		nShipped := 0
		windowDone := false
		for !a.doStop.IsSet() {
			req := a.unifiedAlertsRequest(product, startMs, endMs, cursor)
			var page *UnifiedAlertsPage
			ok, keepRunning := a.callWithRetry(&answered, "PostUnifiedAlertsQuery()", func() error {
				var err error
				page, err = a.s1Client.PostUnifiedAlertsQuery(a.ctx, unifiedAlertsEndpoint, req)
				return err
			})
			if !keepRunning {
				return
			}
			if !ok {
				// Retries exhausted: keep the window and cursor for next time.
				break
			}
			if len(page.Warnings) != 0 && a.conf.ClientOptions.OnWarning != nil {
				a.conf.ClientOptions.OnWarning(fmt.Sprintf("unified alerts partial result: %s", strings.Join(page.Warnings, "; ")))
			}

			a.conf.Lookback.Observe(utils.LookbackObservation{Fetched: uint64(len(page.Edges))})
			var replay []utils.ReplayEvent
			for _, edge := range page.Edges {
				if edge.Node == nil {
					continue
				}
				msg := &protocol.DataMessage{
					EventType:   unifiedAlertsEventType,
					JsonPayload: edge.Node,
					TimestampMs: unifiedAlertTimestamp(edge.Node),
				}
				if a.conf.Lookback != nil {
					replay = append(replay, a.replayEvent(unifiedAlertsEndpoint, edge.Node, msg))
				} else if !a.ship(msg) {
					return
				}
				nShipped++
			}
			if a.conf.Lookback != nil && !a.deliver(replay) {
				return
			}

			next := ""
			if page.PageInfo.EndCursor != nil {
				next = *page.PageInfo.EndCursor
			}
			if !page.PageInfo.HasNextPage || next == "" {
				if page.PageInfo.HasNextPage && a.conf.ClientOptions.OnWarning != nil {
					a.conf.ClientOptions.OnWarning("unified alerts: hasNextPage without an endCursor, ending the window")
				}
				windowDone = true
				break
			}
			cursor = next
		}

		if windowDone {
			cursor = ""
			startMs = endMs + 1
			if isInitialRead {
				isInitialRead = false
				a.conf.Lookback.Observe(utils.LookbackObservation{Completed: 1})
			}
		}
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("fetched %d unified alerts (product=%q)", nShipped, product))
	}
}

// unifiedAlertTimestamp is the alert's detection time (when the source
// product saw the activity), falling back to its creation time in UAM and,
// failing both, the local clock.
func unifiedAlertTimestamp(node map[string]interface{}) uint64 {
	for _, field := range []string{"detectedAt", "createdAt"} {
		s, _ := node[field].(string)
		if s == "" {
			continue
		}
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return uint64(t.UnixMilli())
		}
	}
	return uint64(time.Now().UnixMilli())
}

// uniqueStrings drops repeated values, keeping the first occurrence's order.
func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}
