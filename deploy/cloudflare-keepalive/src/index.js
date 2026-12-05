const DEFAULT_PROXY_HOSTNAME =
  "ccxt-gateway-python-production.up.railway.app";
const DEFAULT_PROXY_PROTOCOL = "https";
const DEFAULT_TARGET_URL =
  `https://${DEFAULT_PROXY_HOSTNAME}/health/ready`;
const MAX_PROXY_TARGET_LENGTH = 8_192;

const ALLOWED_METHODS = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"];
const HOP_BY_HOP_HEADERS = [
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
];
const TEXTUAL_CONTENT_TYPE = /^(text\/|application\/(json|javascript|xml|xhtml\+xml)|application\/[^;]+\+(json|xml))/i;

class WorkerConfigurationError extends Error {}

class ProxyRequestError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

function isEnabled(value) {
  return value === true || String(value ?? "").toLowerCase() === "true";
}

function compileRegex(value, name) {
  if (!value) return undefined;
  try {
    return new RegExp(String(value), "i");
  } catch {
    throw new WorkerConfigurationError(`Invalid ${name} regular expression`);
  }
}

function isBlockedByRegex(value, allowPattern, denyPattern) {
  if (allowPattern && !allowPattern.test(value)) return true;
  return Boolean(denyPattern?.test(value));
}

function validateProxyTarget(env, requestPath) {
  const dockerRegistryMode = isEnabled(env.DOCKER_REGISTRY_MODE);
  let hostname = String(
    env.PROXY_HOSTNAME ||
      (dockerRegistryMode ? "registry-1.docker.io" : DEFAULT_PROXY_HOSTNAME),
  ).trim();
  let protocol = String(env.PROXY_PROTOCOL || DEFAULT_PROXY_PROTOCOL)
    .trim()
    .toLowerCase()
    .replace(/:?$/, ":");

  if (dockerRegistryMode) {
    if (requestPath.includes("/token")) hostname = "auth.docker.io";
    else if (requestPath.includes("/search")) hostname = "index.docker.io";
    protocol = "https:";
  }
  if (protocol !== "https:" && protocol !== "http:") {
    throw new WorkerConfigurationError("PROXY_PROTOCOL must be http or https");
  }

  const configuredHost = hostname;
  if (!configuredHost || /[\\/?#@]/.test(configuredHost)) {
    throw new WorkerConfigurationError("PROXY_HOSTNAME must be a hostname");
  }

  let target;
  try {
    target = new URL(`${protocol}//${configuredHost}`);
  } catch {
    throw new WorkerConfigurationError("PROXY_HOSTNAME is invalid");
  }

  const validatedHostname = target.hostname.toLowerCase();
  if (
    target.username ||
    target.password ||
    target.pathname !== "/" ||
    target.search ||
    target.hash ||
    validatedHostname === "localhost" ||
    validatedHostname.endsWith(".localhost") ||
    validatedHostname.endsWith(".local") ||
    validatedHostname.endsWith(".internal") ||
    validatedHostname.startsWith("[") ||
    /^\d{1,3}(\.\d{1,3}){3}$/.test(validatedHostname)
  ) {
    throw new WorkerConfigurationError(
      "PROXY_HOSTNAME must be a public DNS hostname without a path or credentials",
    );
  }

  return target;
}

function validateExternalHttpsTarget(value, requestUrl) {
  if (!value || value.length > MAX_PROXY_TARGET_LENGTH) {
    throw new ProxyRequestError(400, "invalid_target_url", "A valid target URL is required");
  }

  let target;
  try {
    target = new URL(value);
  } catch {
    throw new ProxyRequestError(400, "invalid_target_url", "The target URL is invalid");
  }

  const hostname = target.hostname.toLowerCase().replace(/\.$/, "");
  const isIpv4Literal = /^\d{1,3}(\.\d{1,3}){3}$/.test(hostname);
  if (
    target.protocol !== "https:" ||
    target.username ||
    target.password ||
    target.hash ||
    (target.port && target.port !== "443") ||
    !hostname.includes(".") ||
    hostname === "localhost" ||
    hostname.endsWith(".localhost") ||
    hostname.endsWith(".local") ||
    hostname.endsWith(".internal") ||
    hostname.endsWith(".lan") ||
    hostname.endsWith(".home") ||
    hostname.endsWith(".home.arpa") ||
    hostname.endsWith(".corp") ||
    hostname.endsWith(".private") ||
    hostname.endsWith(".intranet") ||
    hostname.endsWith(".test") ||
    hostname.endsWith(".example") ||
    hostname.endsWith(".invalid") ||
    hostname.startsWith("[") ||
    isIpv4Literal ||
    hostname === requestUrl.hostname.toLowerCase()
  ) {
    throw new ProxyRequestError(
      403,
      "target_not_allowed",
      "Only public HTTPS hostnames on port 443 can be proxied",
    );
  }

  return target;
}

function getExternalTarget(requestUrl) {
  const targets = requestUrl.searchParams.getAll("url");
  if (targets.length !== 1) {
    throw new ProxyRequestError(400, "invalid_target_url", "Provide exactly one url parameter");
  }
  return validateExternalHttpsTarget(targets[0], requestUrl);
}

function proxyUrlForTarget(target, requestUrl) {
  const proxyUrl = new URL("/proxy", requestUrl.origin);
  proxyUrl.searchParams.set("url", target.toString());
  return proxyUrl;
}

function getFilterDecision(request, requestUrl, env) {
  const pathPattern = compileRegex(env.PATHNAME_REGEX, "PATHNAME_REGEX");
  if (pathPattern && !pathPattern.test(requestUrl.pathname)) {
    return "path_not_allowed";
  }

  const userAgent = request.headers.get("user-agent") || "";
  const ipAddress = request.headers.get("cf-connecting-ip") || "";
  const country = String(
    request.cf?.country || request.headers.get("cf-ipcountry") || "",
  ).toUpperCase();

  const filters = [
    ["user-agent_not_allowed", userAgent, "UA_WHITELIST_REGEX", "UA_BLACKLIST_REGEX"],
    ["ip_not_allowed", ipAddress, "IP_WHITELIST_REGEX", "IP_BLACKLIST_REGEX"],
    [
      "region_not_allowed",
      country,
      "REGION_WHITELIST_REGEX",
      "REGION_BLACKLIST_REGEX",
    ],
  ];

  for (const [reason, value, allowName, denyName] of filters) {
    const allowPattern = compileRegex(env[allowName], allowName);
    const denyPattern = compileRegex(env[denyName], denyName);
    if (isBlockedByRegex(value, allowPattern, denyPattern)) return reason;
  }

  return null;
}

function appendVary(headers, value) {
  const current = headers.get("vary");
  const values = current ? current.split(",").map((part) => part.trim()) : [];
  if (!values.some((part) => part.toLowerCase() === value.toLowerCase())) {
    values.push(value);
  }
  headers.set("vary", values.join(", "));
}

function getCorsDecision(request, env) {
  const origin = request.headers.get("origin");
  if (!origin) return { allowed: true, allowOrigin: null };

  const configuredOrigins = String(env.CORS_ALLOWED_ORIGINS || "*")
    .split(",")
    .map((value) => value.trim())
    .filter(Boolean);
  if (configuredOrigins.includes("*")) {
    return { allowed: true, allowOrigin: "*" };
  }
  if (configuredOrigins.includes(origin)) {
    return { allowed: true, allowOrigin: origin };
  }
  return { allowed: false, allowOrigin: null };
}

function addCorsHeaders(headers, request, env, preflight = false) {
  const { allowOrigin } = getCorsDecision(request, env);
  headers.delete("access-control-allow-origin");
  headers.delete("access-control-allow-credentials");
  if (allowOrigin) {
    headers.set("access-control-allow-origin", allowOrigin);
    if (allowOrigin !== "*") appendVary(headers, "Origin");
  }

  if (preflight) {
    headers.set("access-control-allow-methods", ALLOWED_METHODS.join(", "));
    headers.set(
      "access-control-allow-headers",
      String(
        env.CORS_ALLOWED_HEADERS ||
          "Authorization, Content-Type, Idempotency-Key, X-Request-ID, X-Proxy-Key, X-Upstream-Cookie, X-Upstream-Authorization",
      ),
    );
    headers.set("access-control-max-age", "86400");
    appendVary(headers, "Access-Control-Request-Method");
    appendVary(headers, "Access-Control-Request-Headers");
  }
}

function jsonResponse(payload, status, request, env) {
  const headers = new Headers({ "content-type": "application/json; charset=utf-8" });
  addCorsHeaders(headers, request, env);
  return new Response(
    request.method === "HEAD" ? null : JSON.stringify(payload),
    { status, headers },
  );
}

function buildRedirectTarget(requestUrl, env) {
  let target;
  try {
    target = new URL(String(env.URL302));
  } catch {
    throw new WorkerConfigurationError("URL302 must be a valid URL");
  }
  if (target.protocol !== "https:" && target.protocol !== "http:") {
    throw new WorkerConfigurationError("URL302 must use http or https");
  }

  if (isEnabled(env.KEEP_PATH)) {
    const basePath = target.pathname.replace(/\/+$/, "");
    const incomingPath = requestUrl.pathname.replace(/^\/+/, "");
    target.pathname = `${basePath}/${incomingPath}`.replace(/\/{2,}/g, "/");
    if (requestUrl.search) target.search = requestUrl.search;
  }
  return target;
}

function filterRejection(request, requestUrl, env, reason) {
  if (env.URL302) {
    return Response.redirect(buildRedirectTarget(requestUrl, env).toString(), 302);
  }
  return jsonResponse({ error: "proxy_request_blocked", reason }, 403, request, env);
}

function replaceHostname(value, fromHostname, toHostname) {
  const escaped = fromHostname.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const hostnamePattern = new RegExp(
    `(^|[^a-z0-9.-])${escaped}(?=$|[^a-z0-9.-])`,
    "gi",
  );
  return value.replace(hostnamePattern, (_match, prefix) => `${prefix}${toHostname}`);
}

function removeHopByHopHeaders(headers) {
  const connectionTokens = (headers.get("connection") || "")
    .split(",")
    .map((value) => value.trim().toLowerCase())
    .filter(Boolean);
  for (const name of [...HOP_BY_HOP_HEADERS, ...connectionTokens]) {
    headers.delete(name);
  }
}

function prepareUpstreamRequest(request, requestUrl, destination, isExternalProxy) {
  const upstreamUrl = new URL(destination.toString());
  if (!isExternalProxy) {
    upstreamUrl.pathname = requestUrl.pathname;
    upstreamUrl.search = requestUrl.search;
  }

  const headers = new Headers(request.headers);
  removeHopByHopHeaders(headers);
  const upstreamAuthorization = isExternalProxy
    ? request.headers.get("x-upstream-authorization")
    : null;
  for (const name of [
    "host",
    "cf-connecting-ip",
    "cf-ipcountry",
    "cf-ray",
    "x-proxy-key",
    "x-forwarded-host",
    "x-forwarded-proto",
    "forwarded",
    "cookie",
    "x-upstream-authorization",
  ]) {
    headers.delete(name);
  }

  if (isExternalProxy) headers.delete("authorization");
  if (upstreamAuthorization) headers.set("authorization", upstreamAuthorization);

  const upstreamCookie = request.headers.get("x-upstream-cookie");
  headers.delete("x-upstream-cookie");
  if (upstreamCookie) headers.set("cookie", upstreamCookie);

  const origin = headers.get("origin");
  if (origin === requestUrl.origin) {
    headers.set("origin", destination.origin);
  }
  const referer = headers.get("referer");
  if (referer?.startsWith(`${requestUrl.origin}/`)) {
    headers.set("referer", upstreamUrl.origin);
  }

  const init = {
    method: request.method,
    headers,
    redirect: "manual",
    signal: AbortSignal.timeout(30_000),
  };
  if (request.method !== "GET" && request.method !== "HEAD") {
    init.body = request.body;
  }

  return new Request(upstreamUrl.toString(), init);
}

function rewriteResponseHeaders(response, upstreamHost, workerHost, env) {
  const headers = new Headers(response.headers);
  removeHopByHopHeaders(headers);

  for (const name of ["location", "content-location", "link", "refresh", "set-cookie"]) {
    const value = headers.get(name);
    if (value) headers.set(name, replaceHostname(value, upstreamHost, workerHost));
  }

  if (isEnabled(env.DOCKER_REGISTRY_MODE)) {
    const challenge = headers.get("www-authenticate");
    if (challenge?.includes("auth.docker.io/token")) {
      headers.set(
        "www-authenticate",
        challenge.replaceAll("auth.docker.io/token", `${workerHost}/token`),
      );
    }
  }

  if (isEnabled(env.DEBUG)) {
    headers.delete("content-security-policy");
    headers.delete("content-security-policy-report-only");
  }
  return headers;
}

async function proxyResponse(request, upstreamResponse, requestUrl, upstream, env) {
  const headers = rewriteResponseHeaders(
    upstreamResponse,
    upstream.hostname,
    requestUrl.host,
    env,
  );
  const contentType = headers.get("content-type") || "";
  let body = upstreamResponse.body;

  if (
    body &&
    upstreamResponse.status !== 204 &&
    upstreamResponse.status !== 304 &&
    TEXTUAL_CONTENT_TYPE.test(contentType)
  ) {
    const text = await upstreamResponse.text();
    body = replaceHostname(text, upstream.hostname, requestUrl.host);
    headers.delete("content-length");
    headers.delete("content-encoding");
    headers.delete("etag");
    headers.delete("content-md5");
  }

  addCorsHeaders(headers, request, env);
  return new Response(body, {
    status: upstreamResponse.status,
    statusText: upstreamResponse.statusText,
    headers,
  });
}

function rewriteExternalRedirect(response, targetUrl, requestUrl, request, env) {
  const headers = new Headers(response.headers);
  removeHopByHopHeaders(headers);
  const location = headers.get("location");
  if (location && [301, 302, 303, 307, 308].includes(response.status)) {
    const redirectTarget = validateExternalHttpsTarget(
      new URL(location, targetUrl).toString(),
      requestUrl,
    );
    headers.set("location", proxyUrlForTarget(redirectTarget, requestUrl).toString());
  }
  addCorsHeaders(headers, request, env);
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

async function tokenMatches(candidate, expected) {
  const encoder = new TextEncoder();
  const [candidateHash, expectedHash] = await Promise.all([
    crypto.subtle.digest("SHA-256", encoder.encode(candidate)),
    crypto.subtle.digest("SHA-256", encoder.encode(expected)),
  ]);
  const left = new Uint8Array(candidateHash);
  const right = new Uint8Array(expectedHash);
  let difference = 0;
  for (let index = 0; index < left.length; index += 1) {
    difference |= left[index] ^ right[index];
  }
  return difference === 0;
}

function debugLog(env, event) {
  if (isEnabled(env.DEBUG)) console.log(JSON.stringify(event));
}

export default {
  async fetch(request, env) {
    const requestUrl = new URL(request.url);

    if (requestUrl.pathname === "/" && ["GET", "HEAD"].includes(request.method)) {
      return jsonResponse(
        { worker: "ccxt-gateway-keepalive", status: "online", proxy: "enabled" },
        200,
        request,
        env,
      );
    }

    if (!ALLOWED_METHODS.includes(request.method)) {
      return jsonResponse({ error: "method_not_allowed" }, 405, request, env);
    }

    try {
      const isHealthCheck =
        ["/health/live", "/health/ready"].includes(requestUrl.pathname) &&
        ["GET", "HEAD"].includes(request.method);
      const isExternalProxy = requestUrl.pathname === "/proxy";
      const rejectedFor = getFilterDecision(request, requestUrl, env);
      if (rejectedFor) {
        debugLog(env, { event: "proxy_blocked", reason: rejectedFor, path: requestUrl.pathname });
        return filterRejection(request, requestUrl, env, rejectedFor);
      }

      const { allowed: corsAllowed } = getCorsDecision(request, env);
      if (request.method === "OPTIONS") {
        if (!corsAllowed) {
          return jsonResponse({ error: "origin_not_allowed" }, 403, request, env);
        }
        const headers = new Headers();
        addCorsHeaders(headers, request, env, true);
        return new Response(null, { status: 204, headers });
      }

      const proxyToken = String(env.PROXY_AUTH_TOKEN || "");
      if (isExternalProxy && !proxyToken) {
        return jsonResponse(
          { error: "proxy_auth_not_configured" },
          503,
          request,
          env,
        );
      }
      if (isExternalProxy || (!isHealthCheck && proxyToken)) {
        if (!proxyToken) {
          return jsonResponse(
            { error: "proxy_auth_not_configured" },
            503,
            request,
            env,
          );
        }
        const candidate = request.headers.get("x-proxy-key") || "";
        if (!(await tokenMatches(candidate, proxyToken))) {
          return jsonResponse({ error: "proxy_unauthorized" }, 401, request, env);
        }
      }

      if (!corsAllowed) {
        return jsonResponse({ error: "origin_not_allowed" }, 403, request, env);
      }

      const target = isExternalProxy
        ? getExternalTarget(requestUrl)
        : validateProxyTarget(env, requestUrl.pathname);
      const outgoingRequest = prepareUpstreamRequest(
        request,
        requestUrl,
        target,
        isExternalProxy,
      );
      const startedAt = Date.now();
      const upstreamResponse = await fetch(outgoingRequest);
      const response = isExternalProxy
        ? rewriteExternalRedirect(upstreamResponse, target, requestUrl, request, env)
        : await proxyResponse(request, upstreamResponse, requestUrl, target, env);

      debugLog(env, {
        event: "proxy_request",
        method: request.method,
        path: requestUrl.pathname,
        upstream: target.hostname,
        status: response.status,
        durationMs: Date.now() - startedAt,
      });
      return response;
    } catch (error) {
      const configurationError = error instanceof WorkerConfigurationError;
      const proxyRequestError = error instanceof ProxyRequestError;
      debugLog(env, {
        event: configurationError
          ? "proxy_configuration_error"
          : proxyRequestError
            ? "proxy_request_rejected"
            : "proxy_upstream_error",
        path: requestUrl.pathname,
        error: configurationError || proxyRequestError ? error.message : "upstream request failed",
      });
      return jsonResponse(
        {
          error: configurationError
            ? "proxy_configuration_error"
            : proxyRequestError
              ? error.code
              : "proxy_upstream_failed",
          message:
            configurationError || proxyRequestError
              ? error.message
              : "The upstream request failed",
        },
        configurationError ? 500 : proxyRequestError ? error.status : 502,
        request,
        env,
      );
    }
  },

  async scheduled(_controller, env) {
    const targetUrl = env.TARGET_URL || DEFAULT_TARGET_URL;
    const response = await fetch(targetUrl, {
      method: "GET",
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(15_000),
    });

    if (!response.ok) {
      const detail = (await response.text()).slice(0, 200);
      throw new Error(`Gateway health check returned HTTP ${response.status}: ${detail}`);
    }

    const body = await response.json();
    if (body.status !== "ready") {
      throw new Error(`Gateway is not ready: ${JSON.stringify(body)}`);
    }

    console.log(
      JSON.stringify({
        checkedAt: new Date().toISOString(),
        target: targetUrl,
        status: body.status,
      }),
    );
  },
};
