# 0020. The dashboard is a separate client of the core

Status: Accepted (2026-12). Amends [ADR 0019](0019-clean-content-for-agents.md) and [ADR 0015](0015-dashboard-frontend.md).

## Context

ADR 0019 removed the dashboard to keep SamoBot small. A dashboard is still useful to people: to start a crawl by hand, watch it
and read what an agent will get. The cost ADR 0019 named was not the dashboard itself but how it was woven into the core: it read
the core's tables, shared its authentication pipeline (cookies, CSRF, Origin checks next to the API key) and needed browsing
endpoints, live events and analytics that agents never use.

## Decision

**The dashboard comes back as its own projects, and it is only a client of the core API.**

The solution splits into two groups. Nothing in `SamoBot.Core.*` references anything in `SamoBot.Dashboard.*`.

| Project | Role | References |
|---|---|---|
| `SamoBot.Core` | Domain and application services | none |
| `SamoBot.Core.Adapters` | PostgreSQL, HTTP fetching | Core |
| `SamoBot.Core.Api` | `/v1/crawls` and `/mcp`, API key | Core, Core.Adapters, Core.Contracts, Hosting |
| `SamoBot.Core.Worker` | The four loops of ADR 0019 | Core, Core.Adapters, Hosting |
| `SamoBot.Core.Migrations` | The baseline schema | none |
| `SamoBot.Core.Contracts` | Request and response types of the core API, and `CoreApiClient` | none |
| `SamoBot.Dashboard.Api` | Google sign-in, cookie sessions, CSRF, CORS; forwards crawl calls | Core.Contracts, Hosting |
| `SamoBot.Dashboard.Web` | React frontend (ADR 0015's stack, without Recharts or SignalR) | Dashboard.Api over HTTP |
| `SamoBot.Hosting` | Health probes, forwarded headers | none |
| `SamoBot.Core.Tests`, `SamoBot.Dashboard.Tests` | Tests of each group | their group |

**Data only through the core API.** `SamoBot.Dashboard.Api` holds no connection string. It calls the core API with
`CoreApiClient` and a server-side key (`CoreApi:BaseUrl`, `CoreApi:Key`, sent as `Authorization: Bearer`). The browser never
sees that key: it signs in with Google and holds a session cookie for the dashboard API only. The dashboard API forwards
`/api/v1/crawls` to `/v1/crawls` and relays the core's status and problem details. When the core refuses the server key or cannot
be reached, the dashboard answers `502` rather than `401`, so a misconfiguration never looks like an expired session.

**One addition to the core.** `GET /v1/crawls` lists the caller's crawls, newest first, with a cursor (`limit` 1 to 100, default
20). Agents can use it too. Ownership is the API key, so the dashboard shows every crawl made with the key it holds, including
crawls agents started over REST or MCP. Its users share that key's active-crawl limit and rate limit.

**What the dashboard does not get back:** the host, robots.txt, sitemap and page browsers, search, analytics, live events and
crawl modes. The core does not expose that data, and adding it would grow the core for people rather than agents.

**Security.** The dashboard API keeps the rules of ADR 0009 for browser sessions: an email or domain allowlist checked at
sign-in and on every request, an 8-hour sliding cookie capped at 24 hours, `HttpOnly` and `SameSite=Lax`, `Secure` outside
Development unless `Auth:AllowInsecureCookie`, the `X-Requested-With: samobot` header on state-changing calls, an Origin check on
sign-in, and its own rate limits (signed-in user, anonymous client, sign-in). The core API accepts only the API key.

## Consequences

- Compose runs `dashboard-api` and `dashboard-web` (nginx on `127.0.0.1:8081`, forwarding `/api` to `dashboard-api`) next to the
  core services. The core runs without them.
- Images: `samobot-api`, `samobot-worker` and `samobot-migrations` keep their names; `samobot-dashboard-api` and
  `samobot-dashboard-web` are new.
- CI builds and tests both groups: `SamoBot.Dashboard.Tests` in the check job and a `dashboard-web` job for lint, types, tests and
  the build.
- A change to the core API's contract is a change to `SamoBot.Core.Contracts`, and the compiler shows every dashboard call it
  breaks.
