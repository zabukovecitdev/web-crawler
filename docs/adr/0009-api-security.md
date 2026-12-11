# 0009. API security

Status: Accepted

## Decision

**Authentication (`ApiKeyAuthenticationHandler`, `ApiKeyOptionsValidator`).**
- The API key in `X-Api-Key` is the only scheme (ADR 0019 removed the dashboard, its Google sign-in and its cookie session, and with
  them CSRF, the Origin check and CORS: no browser holds a credential that another site could ride on).
- Keys are compared as SHA-256 digests in fixed time, so neither the content nor the length leaks through timing.
- In Production a configured API key must be long and must not be a well-known placeholder. An empty key is valid and disables
  the API key.

**Pipeline order (`UseSamoBotAuthentication`, `UseSamoBotAuthorization`).** Authentication runs, then rate limiting, then the
`[Authorize]` decision. Rate limiting then knows the caller and still counts the 401s.

**Reverse proxy (`ForwardedHeadersSettings`).** Behind a proxy, the peer address is the proxy's, so every client would share one
rate-limit bucket. `Request.Scheme` would also be http for an https client. Listing
the proxy makes the API read `X-Forwarded-For` and `X-Forwarded-Proto`. Nothing is trusted by default, so a header from any other
peer is ignored and cannot be spoofed.

**Rate limiting (`RateLimitingExtensions`).**
- This is the only rate limiter.
- It keys on the authenticated client, otherwise on the client address. An IPv6 client is limited as a whole /64, because one host owns that many addresses.
- A wrong `X-Api-Key` is a guess, so it gets far fewer attempts (`ApiKeyFailuresPerMinute`).
- The settings are `UserPermitsPerMinute`, `AnonymousPermitsPerMinute` and `ApiKeyFailuresPerMinute`
  (section `RateLimiting`). The old name of the first, `PermitsPerMinute`, is still read when `UserPermitsPerMinute` is not set,
  and the API logs a warning at startup. Remove that fallback once no deployment uses the old name.
- All limiters are token buckets: a short burst is allowed, then requests are admitted at a steady rate.
- The hub is limited like any path. That counts only the HTTP requests that open a connection (negotiate, upgrade), not the
  messages inside it.

**Stored bodies (`PagesController.SetContentHeaders`).** A stored body is untrusted page content. Responses forbid sniffing and
any active use, in case a browser opens them directly. A page with `noarchive` gives 403.
