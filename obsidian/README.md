# Obsidian Security Adapter

Collects activity events from [Obsidian Security](https://www.obsidiansecurity.com/)
into LimaCharlie through Obsidian's GraphQL API (`getEvents`). Obsidian
normalizes activity from the SaaS services connected to it (Salesforce, GitHub,
Microsoft 365, Google Workspace, Okta, …) into a common event model, so this one
adapter brings in activity from every service a tenant has connected to
Obsidian, including services that are not otherwise feeding LimaCharlie.

Events are forwarded in their original Obsidian JSON form; the adapter does not
reshape payloads.

Obsidian's API reference and GraphQL schema are available to customers in the
Obsidian platform (API introspection is disabled on the endpoint).

## Authentication

Create a dedicated API access token in the Obsidian platform under
**Settings → API access tokens** (Obsidian recommends one token per
integration). The adapter sends it as `Authorization: Bearer <token>`.

The token only needs to read events.

## Regions

Obsidian runs a separate API host per region. Set `url` to match the tenant:

| Region | `url` |
|---|---|
| US (default) | `https://api.obsec.io/v1/gql` |
| EU | `https://api.obsec.eu/v1/gql` |
| AU | `https://api.sy.obsec.io/v1/gql` |

A token presented to the wrong region is rejected the same way as an invalid
token.

## Configuration

Durations are Go durations. In a YAML file they can be written as `90s`, `10m`, `24h`; as command-line parameters they are given in nanoseconds.

| Key | Required | Description |
|---|---|---|
| `token` | yes | Obsidian API access token. |
| `url` | no | GraphQL endpoint. Default `https://api.obsec.io/v1/gql` (US). |
| `query` | no | Obsidian DSL expression that further restricts which events are collected, e.g. `service.name: "Salesforce"`. Empty collects every event the token can see. |
| `user_agent` | no | User-Agent header sent to the API. Default `LimaCharlie-USP-Adapter-Obsidian/1.0`. Obsidian rejects Go's default User-Agent with `403 Forbidden`, so leave this unset unless told otherwise. |
| `page_size` | no | Events per request. Default `100`, maximum `1000`. |
| `poll_interval` | no | Wait between polls once caught up. Default `1m`. |
| `initial_lookback` | no | How far back (by processing time) the first poll after start-up reaches. Default `10m`. |
| `settle_delay` | no | How far behind now each poll's window stays, so freshly processed events are searchable before the adapter reads past them. Default `1m`. |
| `dedupe_ttl` | no | How long an event id is remembered to suppress re-shipping. Default `24h`. |
| `max_retry_attempts` | no | Attempts per request on transient errors. Default `3`. |
| `retry_base_delay` / `max_retry_delay` | no | Exponential backoff bounds for retries. Defaults `5s` / `30s`. |

## What the data looks like

Every event ships with event type `obsidian_event`, and its timestamp is the
event's own `datetime` (when the activity happened in the source service).

The adapter requests every scalar field of Obsidian's `Event` type plus the
useful parts of its nested objects: actors and targets, the service, location,
IP intelligence, user agent and the source service's `rawEvent`. It does not
request fields Obsidian marks as alpha, or nested connections that would make
each page much more expensive.

An illustrative event (values are made up):

```json
{
  "id": "evt-6f0c2e",
  "tenantId": "tenant-0001",
  "datetime": "2026-12-08T15:02:11.000Z",
  "processedTime": "2026-12-08T15:04:37.000Z",
  "api": "LoginHistory",
  "rawEventName": "Login",
  "rawEvent": { "EventType": "Login", "LoginType": "Remote Access 2.0", "Status": "Success", "SourceIp": "203.0.113.24" },
  "status": "SUCCESS",
  "isPrivilegedEvent": false,
  "eventFrequency": "COMMON",
  "sessionId": "sess-6f0c2e",
  "humanReadableDescription": { "plain": "Jane Doe logged in to Salesforce" },
  "obsidianEventName": { "type": "AUTHENTICATE", "description": "Authenticate" },
  "service": { "name": "Salesforce", "serviceId": "salesforce" },
  "location": { "city": "Rapid City", "country": "US", "subdivision": "SD", "geoLocationSource": "GEOIP" },
  "ipAddress": { "raw": "203.0.113.24", "asn": "AS64500", "isp": "Example ISP", "isMobile": false },
  "userAgent": { "raw": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)", "browser": { "family": "Chrome", "version": "131.0" } },
  "actors": [{ "__typename": "User", "id": "user-1", "name": "Jane Doe", "entitySubType": "salesforce.User", "isDeleted": false }],
  "targets": []
}
```

Useful fields for D&R rules: `service/name`, `rawEventName`,
`obsidianEventName/type` (Obsidian's cross-service action, e.g. `AUTHENTICATE`,
`DELETE`, `ENABLE`), `status`, `isPrivilegedEvent`, `actors/*/name` and
`ipAddress/raw`.

## How it works

- **Window on processing time.** Each poll asks for events whose
  `processedTime` falls in `[since, now − settle_delay)`, ordered
  `PROCESSED_TIME_ASCENDING`. Filtering on processing time rather than event
  time means an event Obsidian ingests late (its `datetime` is in the past) is
  still collected.
- **Cursor pagination.** Within a window the adapter follows `cursor` while
  `hasMoreResults` is true.
- **Large backlogs.** Without the `bulk` flag, Obsidian's `getEvents` returns at
  most 1000 results per query. Instead of paging deeper, a poll that has read
  1000 results restarts its window from the newest `processedTime` it has
  shipped and polls again immediately, so a backlog of any size is drained in
  1000-event steps.
- **No gaps, no duplicates.** The window's start only moves to a processing
  time the adapter has already shipped through, and the bound is inclusive, so
  an error or restart mid-walk never skips an event; events re-read at that
  boundary are suppressed by an in-memory deduper keyed on the event `id`.
- **Errors.** HTTP 5xx/429, network failures and GraphQL throttling errors are
  retried with exponential backoff. A rejected token (HTTP 401/403 or a GraphQL
  `UNAUTHENTICATED`/`FORBIDDEN` error) is reported as a warning and retried on
  the next poll; it does not stop the adapter, so restoring the token heals it
  without a restart.

### Caveats

- The deduper and the window position are kept in memory. After a restart the
  adapter starts again `initial_lookback` back, so events processed in that
  span may be shipped a second time, and events processed while the adapter was
  down for longer than `initial_lookback` are not collected.
- `rawEvent` is the source service's own payload. Obsidian notes that some
  fields are removed from it for privacy.

## Checking a token before deploying

`check_connection.sh` tests a token the way the adapter uses it: it sends the
adapter's own `getEvents` query, with the same filter, ordering and Bearer auth,
for one processing-time window. It reports whether the token was accepted and
whether events are waiting. It needs `bash`, `curl` and `jq`.

```
./check_connection.sh                    # adapter defaults: last 10m, page of 100
./check_connection.sh --lookback 24h --count
./check_connection.sh --url https://api.obsec.eu/v1/gql --sample
```

Every run prompts for the token on the terminal with echo turned off, so the
token is never shown, never lands in shell history and is never passed on a
command line. The prompt reads the terminal directly, so it still works when
output is piped. For unattended runs only, `--token-from-env` reads
`OBSIDIAN_API_TOKEN` instead; without that flag, the variable is ignored.

Example output:

```
AUTH: OK (token accepted, getEvents query valid)

EVENTS: YES - 250 in this window (3 page(s))
  oldest processedTime : 2026-12-09T15:41:02.000Z
  newest processedTime : 2026-12-09T15:45:11.000Z
  by service:
    84	Salesforce
    83	GitHub
    83	Okta
```

Exit codes: `0` events found, `1` token accepted but no events in the window,
`2` token rejected, `3` other failure (network, HTTP or GraphQL error), `4`
usage error. Run `./check_connection.sh --help` for every option.

## Running

CLI:

```
./general obsidian client_options.identity.installation_key=$INSTALLATION_KEY client_options.identity.oid=$OID client_options.platform=json client_options.sensor_seed_key=obsidian token=$OBSIDIAN_API_TOKEN
```

YAML (`./general obsidian obsidian.yaml`):

```yaml
# Obsidian Security adapter - example configuration.
# Run with:  ./lc_adapter_linux_64 obsidian obsidian.yaml
# This file holds the API token: keep it readable only by the adapter's user
# (chmod 600 obsidian.yaml).
obsidian:
  client_options:
    identity:
      oid: "<your LimaCharlie organization ID>"
      installation_key: "<your installation key>"
    platform: json
    sensor_seed_key: obsidian
    hostname: obsidian

  # Obsidian API access token (Settings > API access tokens), dedicated to this
  # integration.
  token: "<obsidian api token>"

  # GraphQL endpoint for the tenant's region. Default is US.
  #   EU: https://api.obsec.eu/v1/gql
  #   AU: https://api.sy.obsec.io/v1/gql
  url: https://api.obsec.io/v1/gql

  # Optional: only collect events matching this Obsidian DSL expression.
  # query: 'service.name: "Salesforce"'

  # Optional tuning. The values below are the defaults.
  page_size: 100          # events per request, max 1000
  poll_interval: 1m       # wait between polls once caught up
  initial_lookback: 10m   # how far back the first poll after start-up reaches
  settle_delay: 1m        # how far behind now each poll's window stays
  dedupe_ttl: 24h         # how long an event id is remembered
  max_retry_attempts: 3
  retry_base_delay: 5s
  max_retry_delay: 30s
```
