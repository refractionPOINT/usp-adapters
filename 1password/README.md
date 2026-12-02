# 1Password adapter

Collects audit events from the [1Password Events API](https://www.1password.dev/events-api/v3/conventions.md).

The adapter supports two modes, chosen by which credentials you set:

- **Events API v3** (`client_id` + `client_secret`): OAuth 2.0 client
  credentials. This is the upgrade path: 1Password retires the legacy Events
  API (v1/v2) on June 30, 2027.
- **Legacy** (`token`): a bearer token from a legacy Events Reporting
  integration. Behaviour is unchanged from earlier releases.

Setting both `token` and `client_id`/`client_secret` is an error.

## Configuration

| Key | Mode | Required | Description |
|---|---|---|---|
| `endpoint` | both | yes | Region of the 1Password account: `business` (1password.com), `enterprise` (ent.1password.com), `ca` (1password.ca), `eu` (1password.eu), or an `https://` base URL. In v3 mode the region keys and the legacy `https://events.*` hosts map to the matching `https://api.*` host. |
| `client_id` | v3 | yes | Client ID of the 1Password OAuth application. |
| `client_secret` | v3 | yes | Client secret of the 1Password OAuth application. |
| `account` | v3 | no | Account ID to read events from. Defaults to `-`, the account that owns the OAuth application. Letters and digits only. |
| `token` | legacy | yes | Legacy Events API bearer token. |

### Creating the OAuth application (v3)

In 1Password.com, open **Integrations** > **Directory** > **Events reporting** >
**Continue with OAuth**, keep the **View audit events** (`audit-events.view`)
scope selected, and save the client ID and client secret. See
[Authorize your integrations using OAuth 2.0](https://www.1password.dev/events-api/v3/manage-integrations.md).

## What the data looks like

**v3:** every event category (sign-ins, item usage, user and vault changes,
MFA, ...) comes from one stream, `GET /v3/accounts/{account}/audit-events`.
Each element of `results` is shipped unmodified. The event time is
`create_time`. Use `category` and `action` (for example `sign-in.evaluate`,
`vault-item.fill`, `user.mfa.disable`) to tell events apart.

```json
{
  "id": "56YE2TYN2VFYRLNSHKPW5NVT5E",
  "create_time": "2026-11-15T18:36:30.102Z",
  "insert_time": "2026-11-15T18:36:31.883698939Z",
  "category": "sign-in",
  "action": "sign-in.evaluate",
  "actor": {"type": "user", "id": "UQ4ZQ3PFOVGYFLGVDF6BZXQK3E", "name": "Wendy Appleseed", "email": "wendy@example.com"},
  "targets": [{"type": "sign-in", "id": "", "sign_in": {"stage": "credentials"}}],
  "outcome": {"result": "failure", "reason": "invalid-credentials"},
  "context": {"origin": "password_manager", "location": {"ip_address": "192.0.2.10", "region_code": "CA"}}
}
```

**Legacy:** items from `/api/v1/auditevents`, `/api/v1/itemusages` and
`/api/v1/signinattempts`, shipped as returned.

## How it works (v3)

- Requests an access token from `POST {base}/v1/oauth/token` (HTTP Basic) and
  reuses it until a minute before it expires. On a 401, or a 403 with an empty
  body (an expired token), it gets a new token and retries once. A 403 with a
  body means the application lacks the `audit-events.view` scope or `account`
  is wrong; the adapter reports it as an error.
- Polls every 30 seconds. The first query starts at the time the adapter
  started. Each query asks for up to 1000 events per page and follows
  `next_page_token` to the end, then saves the latest `insert_time` as its
  checkpoint.
- `start_time` is exclusive, and an event can become searchable shortly after
  a poll, so each query starts one minute before the checkpoint and skips
  events already shipped by `id`. If a query fails part way, the next poll
  restarts it from the checkpoint without shipping duplicates.
- A 429 waits for `Retry-After` (at most one hour). Rate limits (600 requests
  per minute, 30,000 per hour) are shared by every integration on the
  1Password account, so pages are fetched at most four per second.
- Redirects are not followed, so credentials and tokens only go to the
  configured endpoint. Error responses are logged by HTTP status and
  1Password error code (for example `403 Forbidden permission_denied`) with
  the adapter's own hint; the server's message text is never logged.
- Honours `HTTPS_PROXY` / `NO_PROXY`.

### Coverage limits

- Like the legacy mode, each start of the adapter begins at "now": events
  inserted while the adapter was not running are not collected.
- An event that becomes searchable more than one minute after a later event
  was already returned is not collected. 1Password does not document a
  maximum delay; the one minute overlap covers ties at the checkpoint and
  short indexing delays.
- A single query returning more than 200,000 events keeps memory bounded by
  forgetting older ids; if that query then fails part way, its retry can
  ship some of those events a second time. Nothing is lost.

## Running

Prefer a YAML config file: values passed on the command line are visible in
the process list.

```
./lc_adapter 1password 1password.yaml
```

```yaml
1password:
  client_options:
    identity:
      oid: "<oid>"
      installation_key: "<installation key>"
    platform: "1password"
    sensor_seed_key: "1password"
  endpoint: "business"
  client_id: "<client id>"
  client_secret: "<client secret>"
```
