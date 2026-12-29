# Cortex XDR Adapter

Pulls alerts, incidents and audit logs from the
[Palo Alto Networks Cortex XDR](https://www.paloaltonetworks.com/cortex/cortex-xdr)
public API into LimaCharlie. Records are forwarded in their original Cortex XDR
JSON form; the adapter does not reshape payloads.

All traffic is outbound HTTPS from the adapter to the Cortex tenant API, so
nothing needs to accept inbound connections (unlike syslog or webhook
forwarding from Cortex).

## Feeds

Each feed polls one Cortex XDR endpoint. The feed name becomes the LimaCharlie
event type.

| Event type | Endpoint | Default | Notes |
|---|---|---|---|
| `alert` | `POST /public_api/v2/alerts/get_alerts_multi_events` | on | Alerts with their events. Stamped with `detection_timestamp`. |
| `incident` | `POST /public_api/v1/incidents/get_incidents` | on | Polled on `modification_time`: an incident ships again each time it changes (status, severity, assignee, alerts linked). |
| `management_audit` | `POST /public_api/v1/audits/management_logs` | on | Console and administrator activity. |
| `agent_audit` | `POST /public_api/v1/audits/agents_reports` | off | Agent reports (installs, upgrades, policy changes). These carry no unique id, so they are deduplicated by content. |

Turn feeds on or off with `collect_alerts`, `collect_incidents`,
`collect_management_audit` and `collect_agent_audit`. At least one must stay on.

## How collection works

- Each feed keeps a checkpoint: the newest record time it has seen. Every poll
  asks for records at or after `checkpoint - overlap`, sorted oldest first,
  100 per page.
- The overlap (default 5 minutes) catches records Cortex indexes late. Records
  seen again are dropped by an in-memory deduper, so each ships once.
- A poll fetches at most `max_pages` pages. If it stops there with more
  pending, the feed continues immediately from the checkpoint, so a large
  backlog drains without waiting for the poll interval.
- The checkpoint and deduper live in memory. After a restart, each feed starts
  again `initial_lookback` (default 24 hours) in the past, which re-ships
  records from that window. Lower `initial_lookback` if that matters.
- Errors from the Cortex API (auth failures, 4xx, 5xx, timeouts) are logged as
  warnings and only skip the current poll; they never stop the adapter.
  429 and 5xx responses are retried with exponential backoff first.

## Authentication

In Cortex XDR, go to **Settings → Configurations → Integrations → API Keys** and
click **+ New Key**:

1. Choose a security level. **Advanced** (the default here) signs every
   request with a nonce and timestamp so captured requests cannot be replayed.
   **Standard** sends the key as-is. Set `key_type` to match.
2. Choose a role. **Viewer** is enough for every feed.
3. Copy the key when it is shown; Cortex shows it only once.
4. The **ID** column of the API Keys table gives `api_key_id`.
5. **Copy API URL** gives the tenant hostname for `fqdn`, e.g.
   `api-<tenant>.xdr.us.paloaltonetworks.com`.

The tenant clock and the adapter host clock must agree to within a few
minutes for advanced keys to be accepted.

## Configuration

| Field | Required | Description |
|---|---|---|
| `fqdn` | yes* | Tenant API hostname. A leading `https://` is tolerated. |
| `base_url` | no | Overrides the full API root, scheme included. *Required if `fqdn` is not set. |
| `api_key_id` | yes | The key's numeric ID. |
| `api_key` | yes | The key. |
| `key_type` | no | `advanced` (default) or `standard`. |
| `collect_alerts` | no | Default `true`. |
| `collect_incidents` | no | Default `true`. |
| `collect_management_audit` | no | Default `true`. |
| `collect_agent_audit` | no | Default `false`. |
| `poll_interval` | no | Wait between polls, as a Go duration in nanoseconds. Default `60000000000` (1 minute). |
| `initial_lookback` | no | How far back the first poll after startup reaches, in nanoseconds. Default 24 hours. |
| `overlap` | no | How far before the checkpoint each poll re-queries, in nanoseconds. Default 5 minutes. |
| `max_pages` | no | Pages of 100 records fetched per feed per poll. Default `50`. |
| `dedupe_ttl` | no | How long a record key is remembered, in nanoseconds. Default 7 days. |
| `max_retry_attempts` | no | Attempts per request for 429/5xx/network errors. Default `3`. |
| `retry_base_delay` | no | First retry delay, in nanoseconds. Default 5 seconds; doubles each retry. |
| `max_retry_delay` | no | Retry delay cap, in nanoseconds. Default 60 seconds. |

Use `client_options.platform=json`.

### Command line

```
./general cortex_xdr \
    client_options.identity.installation_key=$INSTALLATION_KEY \
    client_options.identity.oid=$OID \
    client_options.platform=json \
    client_options.sensor_seed_key=cortex-xdr \
    client_options.hostname=cortex-xdr \
    fqdn=$CORTEX_FQDN \
    api_key_id=$CORTEX_API_KEY_ID \
    api_key=$CORTEX_API_KEY
```

### Configuration file

```yaml
cortex_xdr:
  client_options:
    identity:
      oid: "<oid>"
      installation_key: "<installation key>"
    platform: "json"
    sensor_seed_key: "cortex-xdr"
    hostname: "cortex-xdr"
  fqdn: "api-<tenant>.xdr.us.paloaltonetworks.com"
  api_key_id: "<key id>"
  api_key: "<key>"
  key_type: "advanced"
  collect_agent_audit: true
```

## Writing detections

Events arrive with the event types above, so rules can match on them directly:

```yaml
detect:
  event: alert
  op: is
  path: event/severity
  value: high
respond:
  - action: report
    name: cortex-xdr-high-severity-alert
```

Field names are Cortex XDR's own (`severity`, `alert_id`, `events/*/agent_hostname`
and so on); see the Cortex XDR API reference for the full schemas.
