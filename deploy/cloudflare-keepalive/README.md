# Cloudflare keepalive and HTTP proxy

This Worker keeps the Railway Python gateway warm and provides two HTTP proxy
routes: a fixed-upstream gateway route and a key-protected route for public
HTTPS URLs. The latter accepts a destination URL per request, so the separate
`PROXY_AUTH_TOKEN` secret is required before either proxy route can forward
traffic.

## Routes

- `GET /` returns the Worker status JSON.
- `GET /proxy?url=<encoded-https-url>` forwards to a public HTTPS destination.
  It rejects non-HTTPS URLs, nonstandard ports, IP literals, local hostnames,
  credentials, fragments, and requests back to this Worker. Redirects to other
  allowed public HTTPS destinations are rewritten through `/proxy`.
- Other paths are forwarded to the configured upstream with their path and
  query string preserved. The default upstream is the Railway Python gateway.
- Common HTTP methods (`GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`) and
  request bodies are forwarded. `OPTIONS` is handled for CORS preflight.
- The caller's `Authorization` header is passed through to the upstream. For
  protected gateway routes, send `Authorization: Bearer <API_KEY>`. The key is
  not stored by this Worker; it passes through Cloudflare on its way to Railway.
- Response status, headers, and streamed bodies are preserved. Text responses
  and redirect/link headers rewrite the configured upstream hostname to this
  Worker hostname so absolute links continue to use the proxy.
- `GET /health/ready` is forwarded to Railway. The scheduled health check calls
  Railway directly and does not need an API key.

The arbitrary HTTPS route requires `X-Proxy-Key: <PROXY_AUTH_TOKEN>` and fails
closed with HTTP 503 until the secret is configured. If `PROXY_AUTH_TOKEN` is
configured, fixed gateway routes also require it, preserving their existing
behavior. The key is removed before forwarding. The root status route and
`GET`/`HEAD /health/live` and `/health/ready` remain public. The Worker supports
ordinary HTTP requests; it does not tunnel WebSocket connections or rewrite
arbitrary HTML pages and their embedded cross-origin resources.

Example:

```text
https://ccxt-gateway-keepalive.pengmeng518.workers.dev/v1/binance/ticker?symbol=BTC%2FUSDT
```

This is forwarded to:

```text
https://ccxt-gateway-python-production.up.railway.app/v1/binance/ticker?symbol=BTC%2FUSDT
```

For an authenticated request, add the gateway's `Authorization` header. Do not
put API keys in URLs or query strings.

Example arbitrary HTTPS proxy request:

```sh
curl --get 'https://ccxt-gateway-keepalive.pengmeng518.workers.dev/proxy' \
  --data-urlencode 'url=https://example.com/' \
  -H 'X-Proxy-Key: <PROXY_AUTH_TOKEN>'
```

For targets that need a cookie, send it in `X-Upstream-Cookie`; the Worker
converts it to `Cookie` only for the selected destination. Incoming browser
cookies for the Worker are never forwarded.
For targets that need HTTP authorization, use `X-Upstream-Authorization`; the
Worker converts it to `Authorization` for that target. A normal `Authorization`
header is deliberately not forwarded by the arbitrary HTTPS route, which helps
prevent a gateway API key from being sent to an unrelated host. Fixed Railway
gateway routes continue to pass `Authorization` through as before.

## Configuration

Set non-secret values under **Worker → Settings → Variables and Secrets**.
`PROXY_HOSTNAME` is optional; without it the Worker uses the Railway hostname
above. It must contain only a public DNS hostname, without a scheme or path.

| Variable | Default | Purpose |
| --- | --- | --- |
| `PROXY_HOSTNAME` | Railway gateway hostname | Single upstream host for generic proxying |
| `PROXY_PROTOCOL` | `https` | Upstream protocol (`http` or `https`) |
| `PATHNAME_REGEX` | unset | Only forward paths matching this regular expression |
| `UA_WHITELIST_REGEX` / `UA_BLACKLIST_REGEX` | unset | Filter by User-Agent |
| `IP_WHITELIST_REGEX` / `IP_BLACKLIST_REGEX` | unset | Filter by Cloudflare client IP |
| `REGION_WHITELIST_REGEX` / `REGION_BLACKLIST_REGEX` | unset | Filter by Cloudflare country code |
| `URL302` | unset | Redirect filtered requests to this configured URL |
| `KEEP_PATH` | `false` | Append the original path and query to `URL302` |
| `CORS_ALLOWED_ORIGINS` | `*` | Comma-separated browser origins, or `*` |
| `CORS_ALLOWED_HEADERS` | standard gateway headers | Headers allowed in browser preflight requests |
| `DEBUG` | `false` | Emit sanitized request logs; also removes CSP headers from proxied responses |
| `DOCKER_REGISTRY_MODE` | `false` | Enable the reference project's Docker Hub routing (`registry-1`, `auth`, `index`) |
| `TARGET_URL` | Railway `/health/ready` | Target of the scheduled keepalive request |

Configure `PROXY_AUTH_TOKEN` as a Worker **secret** before enabling the proxy.
The proxy routes fail closed with HTTP 503 if it is missing. This is separate
from the gateway `API_KEY`, which continues to be passed in `Authorization`.

IP and region filters inspect Cloudflare-provided request metadata. The Worker
does not log client IPs, authorization headers, query strings, or request
bodies. Keep `DEBUG` disabled unless you need sanitized diagnostics; enabling
it removes Content-Security-Policy headers.

## Keepalive schedule

The Cron Trigger requests the Railway `/health/ready` endpoint every four
minutes (`*/4 * * * *`). The endpoint is public and no credentials are stored
in Cloudflare.

## Deploy

From this directory:

```sh
npx wrangler deploy
```

For dashboard deployment, paste `src/index.js` into the Worker editor. Cron
changes belong under **Settings → Trigger events → Cron triggers**. Keep the
Worker's Cron trigger at every four minutes unless the Railway plan or usage
requirements change.

## Logs

Use `npx wrangler tail ccxt-gateway-keepalive` to inspect sanitized proxy logs
when `DEBUG=true` and scheduled health-check results. Failed health checks
produce failed scheduled invocations.
