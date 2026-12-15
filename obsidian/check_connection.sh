#!/usr/bin/env bash
# check_connection.sh - verify an Obsidian API token the way the obsidian
# adapter uses it, and report whether events are waiting to be collected.
#
# It sends the adapter's own getEvents query (same selection set, filter,
# ordering and Bearer auth) for one processing-time window and prints:
#   - whether the token was accepted
#   - how many events the window holds (first page, or all pages with --count)
#   - the oldest/newest processedTime and a per-service breakdown
#
# The token is always prompted for on the terminal with echo turned off, so it
# is never shown on screen, kept in shell history, or passed on a command line
# (where `ps` could see it). For unattended use only, --token-from-env reads it
# from OBSIDIAN_API_TOKEN instead.
#
# Usage:
#   ./check_connection.sh [options]
#
# Options:
#   --token-from-env   read the token from OBSIDIAN_API_TOKEN instead of
#                      prompting (for automation; no prompt is shown)
#   --url URL          GraphQL endpoint (default https://api.obsec.io/v1/gql;
#                      EU https://api.obsec.eu/v1/gql, AU https://api.sy.obsec.io/v1/gql)
#   --lookback DUR     window start, back from now: 90s, 10m, 24h, 7d (default 10m,
#                      the adapter's initial_lookback)
#   --settle DUR       window end, back from now (default 1m, the adapter's
#                      settle_delay)
#   --limit N          events per page, 1-1000 (default 100, the adapter's page_size)
#   --query DSL        optional Obsidian DSL filter, as the adapter's `query` setting
#   --count            follow the cursor and count every event in the window
#                      (stops at 1000, the non-bulk export ceiling)
#   --sample           print the first event in full
#   -h, --help         show this help
#
# Exit codes:
#   0  token accepted, events found in the window
#   1  token accepted, no events in the window
#   2  token rejected (HTTP 401/403 or GraphQL UNAUTHENTICATED/FORBIDDEN)
#   3  any other failure (network, HTTP error, GraphQL error, bad response)
#   4  usage error or missing dependency

set -euo pipefail

URL="https://api.obsec.io/v1/gql"
# Same User-Agent the adapter sends (Obsidian rejects Go's default with 403).
USER_AGENT="LimaCharlie-USP-Adapter-Obsidian/1.0"
LOOKBACK="10m"
SETTLE="1m"
LIMIT=100
DSL=""
COUNT_ALL=0
SAMPLE=0
TOKEN_FROM_ENV=0
EXPORT_CEILING=1000

usage() { sed -n '2,/^set -euo/p' "$0" | sed -e '$d' -e 's/^# \{0,1\}//'; }
die() { echo "error: $*" >&2; exit 4; }

while [ $# -gt 0 ]; do
  case "$1" in
    --url) URL="${2:?--url needs a value}"; shift 2 ;;
    --lookback) LOOKBACK="${2:?--lookback needs a value}"; shift 2 ;;
    --settle) SETTLE="${2:?--settle needs a value}"; shift 2 ;;
    --limit) LIMIT="${2:?--limit needs a value}"; shift 2 ;;
    --query) DSL="${2:?--query needs a value}"; shift 2 ;;
    --count) COUNT_ALL=1; shift ;;
    --sample) SAMPLE=1; shift ;;
    --token-from-env) TOKEN_FROM_ENV=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; die "unknown option: $1" ;;
  esac
done

for dep in curl jq; do
  command -v "$dep" >/dev/null 2>&1 || die "$dep is required"
done

# to_seconds converts 90s / 10m / 24h / 7d (or bare seconds) to seconds.
to_seconds() {
  case "$1" in
    *[!0-9smhd]*|"") return 1 ;;
    *d) echo $(( ${1%d} * 86400 )) ;;
    *h) echo $(( ${1%h} * 3600 )) ;;
    *m) echo $(( ${1%m} * 60 )) ;;
    *s) echo "${1%s}" ;;
    *) echo "$1" ;;
  esac
}
LOOKBACK_S=$(to_seconds "$LOOKBACK") || die "bad --lookback: $LOOKBACK"
SETTLE_S=$(to_seconds "$SETTLE") || die "bad --settle: $SETTLE"
case "$LIMIT" in *[!0-9]*|"") die "bad --limit: $LIMIT" ;; esac
[ "$LIMIT" -ge 1 ] && [ "$LIMIT" -le 1000 ] || die "--limit must be 1-1000"
[ "$LOOKBACK_S" -gt "$SETTLE_S" ] || die "--lookback must be longer than --settle"

WORK=""
TTY_STATE=""
cleanup() {
  # Always give the terminal its echo back, however the script ends.
  if [ -n "$TTY_STATE" ]; then
    stty "$TTY_STATE" </dev/tty 2>/dev/null || true
  fi
  if [ -n "$WORK" ]; then rm -rf "$WORK"; fi
}
trap cleanup EXIT
trap 'echo >&2; exit 130' INT TERM HUP

# prompt_token reads the token from the controlling terminal with echo off.
# It reads /dev/tty rather than stdin, so the prompt still appears (and the
# token is still hidden) when stdin or stdout is redirected.
prompt_token() {
  { : </dev/tty; } 2>/dev/null ||
    die "no terminal to prompt on; for unattended runs use --token-from-env with OBSIDIAN_API_TOKEN set"
  TTY_STATE=$(stty -g </dev/tty) || die "cannot read terminal settings"
  printf 'Obsidian API token (input hidden): ' >/dev/tty
  stty -echo </dev/tty
  IFS= read -r OBSIDIAN_API_TOKEN </dev/tty || OBSIDIAN_API_TOKEN=""
  stty "$TTY_STATE" </dev/tty
  TTY_STATE=""
  printf '\n' >/dev/tty
}

if [ "$TOKEN_FROM_ENV" = 1 ]; then
  [ -n "${OBSIDIAN_API_TOKEN:-}" ] || die "--token-from-env given but OBSIDIAN_API_TOKEN is not set"
else
  OBSIDIAN_API_TOKEN=""
  prompt_token
fi
# Trim surrounding whitespace (a stray space or CR from a paste), as the
# adapter does.
OBSIDIAN_API_TOKEN="${OBSIDIAN_API_TOKEN#"${OBSIDIAN_API_TOKEN%%[![:space:]]*}"}"
OBSIDIAN_API_TOKEN="${OBSIDIAN_API_TOKEN%"${OBSIDIAN_API_TOKEN##*[![:space:]]}"}"
[ -n "$OBSIDIAN_API_TOKEN" ] || die "empty token"

# Window bounds, computed in jq so date math is the same on Linux and macOS.
SINCE=$(jq -nr --argjson s "$LOOKBACK_S" '(now - $s) | strftime("%Y-%m-%dT%H:%M:%SZ")')
UNTIL=$(jq -nr --argjson s "$SETTLE_S" '(now - $s) | strftime("%Y-%m-%dT%H:%M:%SZ")')

# The adapter's getEvents query. obsidian/check_connection_test.go fails if this
# drifts from eventsQuery in obsidian/api.go; keep them identical.
read -r -d '' QUERY <<'GRAPHQL' || true
query getEvents($filter: EventFilter, $limit: Limit, $token: ID, $query: String) {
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
}
GRAPHQL

WORK=$(mktemp -d)  # removed by cleanup on exit
# The auth header lives in a private file passed with -H @file, keeping the
# token out of curl's argv.
( umask 077; printf 'Authorization: Bearer %s\n' "$OBSIDIAN_API_TOKEN" > "$WORK/auth" )

# fetch_page CURSOR -> writes $WORK/resp, sets HTTP_CODE; returns curl's status.
fetch_page() {
  jq -n --arg q "$QUERY" --arg since "$SINCE" --arg until "$UNTIL" \
    --argjson limit "$LIMIT" --arg token "$1" --arg dsl "$DSL" '
    {operationName: "getEvents", query: $q,
     variables: ({filter: {processedTime: {GTE: $since, LT: $until}}, limit: $limit}
       + (if $token != "" then {token: $token} else {} end)
       + (if $dsl != "" then {query: $dsl} else {} end))}' > "$WORK/body"
  HTTP_CODE=$(curl -sS --max-time 60 -o "$WORK/resp" -w '%{http_code}' \
    -X POST "$URL" \
    -A "$USER_AGENT" -H @"$WORK/auth" \
    -H 'Content-Type: application/json' -H 'Accept: application/json' \
    --data-binary @"$WORK/body") || return 1
}

echo "Endpoint : $URL"
echo "Window   : processedTime >= $SINCE and < $UNTIL (lookback $LOOKBACK, settle $SETTLE)"
[ -n "$DSL" ] && echo "Filter   : $DSL"
echo

if ! fetch_page ""; then
  echo "RESULT: FAILED - could not reach $URL (network/DNS/TLS error above)"
  exit 3
fi

body_excerpt() { head -c 400 "$WORK/resp"; echo; }

if [ "$HTTP_CODE" = "401" ] || [ "$HTTP_CODE" = "403" ]; then
  echo "AUTH: REJECTED (HTTP $HTTP_CODE)"
  body_excerpt
  echo "Check the token is active and that --url matches the tenant's region."
  exit 2
fi
if [ "$HTTP_CODE" != "200" ]; then
  echo "RESULT: FAILED - HTTP $HTTP_CODE"
  body_excerpt
  exit 3
fi
if ! jq -e . "$WORK/resp" >/dev/null 2>&1; then
  echo "RESULT: FAILED - response is not JSON"
  body_excerpt
  exit 3
fi

# GraphQL errors arrive with HTTP 200.
if jq -e '(.errors // []) | length > 0' "$WORK/resp" >/dev/null; then
  if jq -e '[.errors[].extensions.code? // "" | ascii_upcase]
            | any(. == "UNAUTHENTICATED" or . == "FORBIDDEN" or . == "UNAUTHORIZED")' "$WORK/resp" >/dev/null; then
    echo "AUTH: REJECTED (GraphQL $(jq -r '[.errors[].extensions.code? // empty] | unique | join(", ")' "$WORK/resp"))"
    jq -r '.errors[].message' "$WORK/resp"
    echo "Check the token is active and that --url matches the tenant's region."
    exit 2
  fi
  if ! jq -e '.data.getEvents | type == "object"' "$WORK/resp" >/dev/null; then
    echo "AUTH: accepted (HTTP 200), but the query failed:"
    jq -r '.errors[] | "  - \(.message)" + (if .extensions.code then " [\(.extensions.code)]" else "" end)' "$WORK/resp"
    exit 3
  fi
  echo "WARNING: partial GraphQL errors (the adapter keeps the data and logs these):"
  jq -r '.errors[] | "  - \(.message)"' "$WORK/resp"
  echo
fi

if ! jq -e '.data.getEvents.hasMoreResults | type == "boolean"' "$WORK/resp" >/dev/null; then
  echo "RESULT: FAILED - response has no data.getEvents.hasMoreResults"
  body_excerpt
  exit 3
fi

echo "AUTH: OK (token accepted, getEvents query valid)"

jq -c '.data.getEvents.results // [] | .[]' "$WORK/resp" > "$WORK/events"
HAS_MORE=$(jq -r '.data.getEvents.hasMoreResults' "$WORK/resp")
CURSOR=$(jq -r '.data.getEvents.cursor // ""' "$WORK/resp")
PAGES=1
TRUNCATED=0

if [ "$COUNT_ALL" = 1 ]; then
  SEEN=""
  while [ "$HAS_MORE" = "true" ]; do
    if [ -z "$CURSOR" ]; then
      echo "WARNING: hasMoreResults is true but no cursor was returned"
      break
    fi
    case " $SEEN " in *" $CURSOR "*) echo "WARNING: repeated cursor; stopping"; break ;; esac
    SEEN="$SEEN $CURSOR"
    if [ "$(wc -l < "$WORK/events")" -ge "$EXPORT_CEILING" ]; then
      TRUNCATED=1
      break
    fi
    if ! fetch_page "$CURSOR" || [ "$HTTP_CODE" != "200" ] || \
       ! jq -e '.data.getEvents | type == "object"' "$WORK/resp" >/dev/null 2>&1; then
      echo "WARNING: page $((PAGES + 1)) failed (HTTP ${HTTP_CODE:-none}); counts below cover $PAGES page(s)"
      break
    fi
    jq -c '.data.getEvents.results // [] | .[]' "$WORK/resp" >> "$WORK/events"
    HAS_MORE=$(jq -r '.data.getEvents.hasMoreResults' "$WORK/resp")
    CURSOR=$(jq -r '.data.getEvents.cursor // ""' "$WORK/resp")
    PAGES=$((PAGES + 1))
  done
fi

N=$(wc -l < "$WORK/events" | tr -d ' ')
if [ "$HAS_MORE" = "true" ]; then MORE="+"; else MORE=""; fi

echo
if [ "$N" -eq 0 ]; then
  echo "EVENTS: none in this window (try a longer --lookback, e.g. --lookback 24h)"
  exit 1
fi

if [ -n "$MORE" ] && [ "$COUNT_ALL" = 0 ]; then
  echo "EVENTS: YES - $N on the first page, more waiting (hasMoreResults=true; use --count for a total)"
elif [ "$TRUNCATED" = 1 ] || [ -n "$MORE" ]; then
  echo "EVENTS: YES - at least $N over $PAGES page(s) (stopped at the $EXPORT_CEILING-result export ceiling; the adapter drains the rest)"
else
  echo "EVENTS: YES - $N in this window ($PAGES page(s))"
fi

jq -rs '
  "  oldest processedTime : \(map(.processedTime) | min)",
  "  newest processedTime : \(map(.processedTime) | max)",
  "  by service:",
  (group_by(.service.name // "unknown")
   | map({k: (.[0].service.name // "unknown"), n: length})
   | sort_by(-.n)[] | "    \(.n)\t\(.k)")' "$WORK/events"

if [ "$SAMPLE" = 1 ]; then
  echo
  echo "First event:"
  head -n 1 "$WORK/events" | jq .
fi
exit 0
