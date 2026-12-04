# Cloudflare keepalive and HTTP proxy

This Worker keeps the Railway Python gateway warm and provides a configurable
HTTP reverse proxy. It does not accept a destination URL from the caller. The
upstream hostname is selected by Worker configuration, which prevents the
Worker from becoming an unrestricted open proxy.

## Routes

- `GET /` returns the Worker status JSON.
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

To require a separate key before proxying, add `PROXY_AUTH_TOKEN` as a Worker
**secret**. Clients then send it in `X-Proxy-Key`; the Worker removes that
header before forwarding. This is separate from the gateway `API_KEY`, which
continues to be passed in `Authorization`.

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
