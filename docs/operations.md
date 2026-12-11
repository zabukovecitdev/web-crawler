# Operations

How to run, configure and secure SamoBot. The design behind it is in [architecture.md](architecture.md), and the reasons are
in the [ADRs](adr/README.md).

## Run with Docker Compose

```bash
cp .env.example .env
openssl rand -hex 32   # put the output in .env as SAMOBOT_API_KEY
docker compose up --build
```

This starts PostgreSQL, the migrations, the worker, the core API (port 5080) and the dashboard (port 8081). A database from before ADR 0019 holds the old
schema, and the migration refuses to run on it: drop it first with `docker compose down -v`.

| Service (`compose.yaml`) | Published on | Notes |
|---|---|---|
| `api` | `127.0.0.1:5080` | REST under `/v1/crawls`, MCP at `/mcp` |
| `postgres` | `127.0.0.1:5432` | PostgreSQL 16, database, user and default password `samobot` |
| `migrations` | | Runs once; the worker and the API start after it succeeds |
| `worker` | | The seeding, crawl, completion and retention loops |
| `dashboard-web` | `127.0.0.1:8081` | nginx with the dashboard build; forwards `/api` to `dashboard-api` |
| `dashboard-api` | | Google sign-in and sessions; calls `api` with `SAMOBOT_API_KEY` (ADR 0020) |

Clients send the key as `X-Api-Key` or `Authorization: Bearer`. The API and the MCP tools are described in
[api-contract.md](api-contract.md).

## Environment variables

Compose reads `.env` next to `compose.yaml` (copy `.env.example`).

| Variable | Default | Sets |
|---|---|---|
| `SAMOBOT_API_KEY` | none, required | `Api:Key` of the API (see [API key](#api-key)) |
| `POSTGRES_PASSWORD` | `samobot` | The PostgreSQL password and the connection strings. Avoid `;`, `=` and spaces in it. |
| `CRAWLER_MAX_PAGES_PER_JOB` | `5000` | `Crawler:MaxPagesPerJob` |
| `CRAWLER_RETENTION_DAYS` | `7` | `Crawler:RetentionDays` |
| `CRAWLER_MAX_ACTIVE_JOBS` | `5` | `Crawler:MaxActiveJobsPerClient` |
| `GOOGLE_CLIENT_ID` | empty | `Google:ClientId` of the dashboard API and the Google button of the dashboard build. Empty disables sign-in. |
| `AUTH_ALLOWED_EMAILS`, `AUTH_ALLOWED_DOMAINS` | empty | Who may sign in to the dashboard, comma-separated. Both empty: nobody. |
| `AUTH_ALLOW_INSECURE_COOKIE` | `true` | Lets the session cookie travel over plain http on localhost. Set `false` behind HTTPS. |

## Crawl limits

The section `Crawler` holds the limits of a crawl. The API reads them when it starts a crawl, and the worker reads
`RetentionDays` too.

| Setting | Default | Meaning |
|---|---|---|
| `MaxPagesPerJob` | `5000` | The largest `maxPages` of a site crawl |
| `DefaultSitePages` | `100` | The `maxPages` of a site crawl that sends none |
| `MaxDepth` | `10` | The largest `maxDepth` of a site crawl |
| `DefaultSiteDepth` | `5` | The `maxDepth` of a site crawl that sends none |
| `RetentionDays` | `7` | Days after which a crawl, its URLs and its pages are deleted |
| `MaxActiveJobsPerClient` | `5` | Crawls one API key may have seeding or running at a time; one more answers `429` |

A site crawl reads the sitemaps of its host once, when it starts (the `seeding` status), and adds up to `maxPages` of their
URLs. A worker must be running for a site crawl to leave `seeding`. See [ADR 0008](adr/0008-sitemaps.md).

## Security settings

### API key

`SAMOBOT_API_KEY` is required. In Production (the Docker images) the API refuses to start when the key is shorter than 32
characters or a placeholder such as `change-me`; an existing deployment with a short key must be changed.

### Ports

Compose binds every published port (PostgreSQL and the API) to `127.0.0.1`. The database password defaults to a development
value; set `POSTGRES_PASSWORD` in `.env` before publishing on another interface, and then only behind a firewall.

### Rate limits

Token buckets in the API (`Hosting/RateLimitingExtensions.cs`, section `RateLimiting`), answering `429` with `Retry-After`.

| Setting (`RateLimiting:`) | Default | Applies to |
|---|---|---|
| `UserPermitsPerMinute` | 300 | Each authenticated client (the API key). The deprecated `PermitsPerMinute` is still read when this one is not set, and logs a warning at startup. |
| `AnonymousPermitsPerMinute` | 120 | Each anonymous client address |
| `ApiKeyFailuresPerMinute` | 10 | A key (`X-Api-Key` or `Authorization: Bearer`) that does not match |

A bucket holds a burst (a fifth of the per-minute rate, at least 3) and refills steadily. The limiter runs after authentication
and before authorization, so unauthenticated calls to protected endpoints are counted too. Each MCP call is one request.

The API reads the client address and scheme from `X-Forwarded-For` and `X-Forwarded-Proto` only from the networks in
`ForwardedHeaders:KnownProxies` and `ForwardedHeaders:KnownNetworks`. Compose trusts none, because the API port is published
directly. Behind a reverse proxy, add its network there; otherwise every client behind the proxy shares one bucket. Never trust a
network that a client can reach directly, since such a client could forge these headers.

This limiter is the only one.
Counters are in memory, so limits are per API instance.

### Dashboard

The dashboard API (`SamoBot.Dashboard.Api`) holds no database connection. It needs `CoreApi:BaseUrl` (compose:
`http://api:8080`) and `CoreApi:Key` (the core API key), and refuses to start without them. It answers `502` when the core
refuses the key or cannot be reached. Its own rate limits (section `RateLimiting`) are `UserPermitsPerMinute` (300, per
signed-in user), `AnonymousPermitsPerMinute` (120) and `SignInPermitsPerMinute` (10). Compose trusts `X-Forwarded-For` from
private networks there, because nginx sits in front of it; never publish its port. Everyone signed in to the dashboard shares
the core key, so they share its active-crawl and rate limits, and they see every crawl made with that key.

For `dotnet run`, the dashboard API listens on http://localhost:5090 and allows the Vite origins in Development. Set
`CoreApi__Key` to the core key. See `src/SamoBot.Dashboard.Web/README.md` for the frontend.

## Swagger

Swagger is served only in Development (`dotnet run`).

## Tests

```bash
dotnet build SamoBot.sln -warnaserror
dotnet test src/SamoBot.Core.Tests --filter "Category!=Integration"
dotnet test src/SamoBot.Core.Tests --filter "Category=Integration"   # needs Docker
dotnet test src/SamoBot.Dashboard.Tests
cd src/SamoBot.Dashboard.Web && npm ci && npm run lint && npm run typecheck && npm test && npm run build
```

`scripts/smoke-test.sh` checks a running stack end to end: the API probes, the API key, a page crawl of one public page
(`https://example.com/` by default, `SMOKE_URL` and `SMOKE_QUERY` change it) with its Markdown, the idempotent replay and the
`422` for other options, a site crawl limited to 3 pages (it asserts the limit, not what the sitemap holds), the crawl list, the tool list
of the MCP endpoint, and that the dashboard serves its app and its API needs a session. It needs internet access and `SAMOBOT_API_KEY` from `.env`:

```bash
docker compose up -d --build
set -a; . ./.env; set +a
scripts/smoke-test.sh
```

The Smoke test workflow runs it on every pull request and every push to `main`, then stops the dashboard API, the API and the worker and checks
that each exits with 0 (the graceful shutdown of ADR 0017).

Mutation testing is described in [mutation-testing.md](mutation-testing.md).
