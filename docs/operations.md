# Operations

How to run, configure and secure Ostra.Crawler. The design behind it is in [architecture.md](architecture.md), and the reasons are
in the [ADRs](adr/README.md).

## Run with Docker Compose

```bash
cp .env.example .env
openssl rand -hex 32   # put the output in .env as DASHBOARD_API_KEY
docker compose up --build
```

This starts PostgreSQL, RustFS (S3 storage, console at http://localhost:9001/rustfs/console/), Meilisearch, the migrations, the
worker and the API (port 5080).

| Service (`compose.yaml`) | Published on | Notes |
|---|---|---|
| `api` | `127.0.0.1:5080` | REST under `/api/v1` and MCP at `/mcp` |
| `postgres` | `127.0.0.1:5432` | PostgreSQL 16, database, user and default password `ostra_crawler` |
| `rustfs` | `127.0.0.1:9000`, `127.0.0.1:9001` | S3 API and console |
| `meilisearch` | `127.0.0.1:7700` | Meilisearch v1.11 |
| `migrations` | | Runs once; the worker and the API start after it succeeds |
| `worker` | | The crawl, parse, index and job completion loops |
| `chrome` | | Only with the profile `js` (see [JavaScript rendering](#javascript-rendering)) |

Every long-running service has a health check, a memory reservation and a memory limit (`deploy.resources` in `compose.yaml`).
The API and worker check `/health/ready`, Chrome checks `/json/version`; `migrations` has no check because it exits when done.
A service that goes over its limit is killed and restarted by `restart: unless-stopped`; raise the limit in `compose.yaml` for heavy crawls.

Scripts and agents send the key in the header `X-Api-Key`. Start a crawl with `POST /api/v1/crawls`, poll
`GET /api/v1/crawls/{token}` and read the cleaned Markdown from `GET /api/v1/crawls/{token}/content`; the same three operations
are MCP tools at `/mcp` (see [the API contract](api-contract.md)). The [search MCP server](../src/Ostra.Crawler.Mcp/README.md) does not call
the API: it reads Meilisearch directly and needs no API key.

## Environment variables

Compose reads `.env` next to `compose.yaml` (copy `.env.example`).

| Variable | Default | Sets |
|---|---|---|
| `DASHBOARD_API_KEY` | none, required | `DashboardApi:Key` of the API (see [API key](#api-key)) |
| `POSTGRES_PASSWORD` | `ostra_crawler` | The PostgreSQL password and the connection strings. Avoid `;`, `=` and spaces in it. |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | `minioadmin` | RustFS credentials and `MinIO:AccessKey`, `MinIO:SecretKey` |
| `MEILI_MASTER_KEY` | `masterKey` | Meilisearch master key and `Meilisearch:ApiKey` |
| `CHROME_RENDERING_ENABLED` | `false` | `ChromeRendering:Enabled` of the worker |
| `CRAWLER_MAX_URLS_PER_JOB` | `50000` | `Crawler:MaxUrlsPerJob` (see [What a crawl fetches](#what-a-crawl-fetches)) |

## What a crawl fetches

`POST /api/v1/crawls` fetches exactly the requested URL: no depth, no links followed, no sitemap; see
[ADR 0021](adr/0021-one-url-per-crawl.md). A redirect of the URL may lead to any host. `renderJs` switches Chrome rendering on for the
crawl (the worker needs `ChromeRendering:Enabled`). Robots rules, directives and per-host pacing apply as always.

The limits of the server are in `Crawler`:

| Setting | Default | Meaning |
|---|---|---|
| `MaxUrlsPerJob` | `50000` | The ceiling of the URL limit of every crawl . A crawl without a limit gets it. Environment variable `Crawler__MaxUrlsPerJob`, `CRAWLER_MAX_URLS_PER_JOB` in `.env` |
| `MaxActiveCrawlsPerClient` | `5` | Crawls one client may have queued or running at once |
| `DefaultFreshnessSeconds` | `3600` | How old a stored copy of a page may be and still be returned instead of fetching the page again, when the request sets no `maxAgeSeconds` |
| `MinFreshnessSeconds` | `300` | The floor of `maxAgeSeconds`: a client cannot make Ostra fetch one page more often than this |
| `FailureFreshnessSeconds` | `300` | How long a crawl that found no page (404, robots disallow, blocked address) is returned instead of trying again |
| `StalePendingSeconds` | `60` | A crawl still `Pending` after this long never started (its request died between insert and start); it is not reused, and the next request for the page cancels it |

The API reads the limits when it creates the job, so set them on the `api` service; `compose.yaml` passes
`Crawler__MaxUrlsPerJob` to the `api` and the `worker`. The settings are stored on the job, so changing a limit affects new crawls only.

### Upgrading

Migration `031_AddCrawlModes` drops the old `MaxDepth` and `MaxUrls` columns of `CrawlJobs`, which a worker of the previous version
still reads. Migration `035_DropSitemapTables` drops the sitemap tables ([ADR 0022](adr/0022-remove-sitemaps.md)); it cannot be
reversed, so take a backup first and let running `site` crawls finish before you deploy: after it nothing seeds them from a sitemap.
**Stop the workers before migrating** (`docker compose stop worker`, run the migrations, start the new worker). Migration
`032_AddSitemapUrlsHostIdIndex` builds an index `CONCURRENTLY`, so crawling continues while it runs.

## Security settings

### API key

`DASHBOARD_API_KEY` is required. In Production (the Docker images) the API refuses to start when the key is shorter than 32
characters or a placeholder such as `change-me`; an existing deployment with a short key must be changed.

### Ports

Compose binds every published port (PostgreSQL, RustFS, Meilisearch, the API) to `127.0.0.1`. The database, storage and search
credentials default to development values; set `POSTGRES_PASSWORD`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` and `MEILI_MASTER_KEY` in
`.env` before publishing on another interface, and then only behind a firewall.

### Rate limits

Token buckets in the API (`Hosting/RateLimitingExtensions.cs`, section `RateLimiting`), answering `429` with `Retry-After`.

| Setting (`RateLimiting:`) | Default | Applies to |
|---|---|---|
| `UserPermitsPerMinute` | 300 | Each API client (one bucket per client id). The deprecated `PermitsPerMinute` is still read when this one is not set, and logs a warning at startup. |
| `AnonymousPermitsPerMinute` | 120 | Each anonymous client address |
| `ApiKeyFailuresPerMinute` | 10 | An `X-Api-Key` that does not match |
| `CrawlStartPermitsPerMinute` | 10 | New crawls per client, from `POST /api/v1/crawls` and MCP together |

A bucket holds a burst (a fifth of the per-minute rate, at least 3) and refills steadily. The limiter runs after authentication
and before authorization, so unauthenticated calls to protected endpoints are counted too.

The API reads the client address and scheme from `X-Forwarded-For` and `X-Forwarded-Proto` only from the networks in
`ForwardedHeaders:KnownProxies` and `ForwardedHeaders:KnownNetworks` (compose trusts the private ranges); otherwise every client
behind a proxy would share one bucket. Never publish the API port to the internet directly, since a direct client could forge these headers.

Counters are in memory, so request limits are per API instance. The cap on running crawls per client (`Crawler:MaxActiveCrawlsPerClient`, 5) is kept in the database and holds across instances.

## fetch_page

The MCP tool `fetch_page` waits for a crawl inside one call. Its limits are in `Mcp:FetchPage`:

| Setting | Default | Meaning |
|---|---|---|
| `DefaultWaitSeconds` | `30` | How long a call waits when it sets no `waitSeconds` |
| `MaxWaitSeconds` | `55` | The longest wait a call may ask for. Keep it below the idle timeout of any proxy or ingress in front of the API |
| `DefaultMaxChars` | `20000` | The Markdown slice returned when a call sets no `maxChars` (about 5,000 tokens) |

A waiting call polls the database (after 250 ms, 500 ms, then every second). Shutdown ends every wait at once with a not-ready
result, and the crawl carries on in the worker, so the API needs no grace period longer than usual.

## JavaScript rendering

Pages that need JavaScript can be rendered with headless Chrome. It is off by default:

```bash
CHROME_RENDERING_ENABLED=true docker compose --profile js up --build
```

The `chrome` service sits on two networks of its own: `browser` (internal, shared only with the worker) and `chrome_egress` (a
bridge with the fixed subnet `172.31.250.0/24`). It is not on the default network, so Chrome cannot reach PostgreSQL, RustFS,
Meilisearch or the API. The worker reaches it at `http://172.31.251.10:9222` (an IP, because the DevTools endpoint rejects other
`Host` headers).

Chrome resolves host names itself, so the address checks of the crawler cannot close a DNS rebinding window completely. The
network is the control: drop new connections from the egress subnet to private and special ranges on the Docker host.

```bash
iptables -I DOCKER-USER -s 172.31.250.0/24 -m conntrack --ctstate NEW \
  -d 10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,169.254.0.0/16,100.64.0.0/10,127.0.0.0/8 -j DROP
```

On a cloud deployment use the provider's egress controls (security group or network policy) for the same ranges, including the
metadata address 169.254.169.254. This setup has not been verified end to end here (no Docker available); run
`docker compose --profile js up` once and crawl a JavaScript page before relying on it.

## Run on Kubernetes

The manifests live in a separate deploy repository; CI here publishes the images to GHCR, tagged with the commit SHA. A `vX.Y.Z` git
tag also publishes `X.Y.Z` and `X.Y`. The grace periods, the API's preStop hook and the probe settings it must use are in [ADR 0017](adr/0017-health-probes-and-shutdown.md).

## Swagger

Swagger is served only in Development (`dotnet run`).

## Tests

```bash
dotnet build Ostra.Crawler.sln -warnaserror
dotnet test src/Ostra.Crawler.Tests --filter "Category!=Integration"
dotnet test src/Ostra.Crawler.Tests --filter "Category=Integration"   # needs Docker
```

`scripts/smoke-test.sh` checks a running stack end to end: the API probes, the API key, a crawl of one public page
(`https://example.com/` by default, `SMOKE_URL` and `SMOKE_QUERY` change it), search, the stored page and its Markdown, the crawl
through `POST /api/v1/crawls` (it asserts that only the requested page was fetched), and the MCP tools. It needs internet access and `DASHBOARD_API_KEY` from `.env`:

```bash
docker compose up -d --build
set -a; . ./.env; set +a
scripts/smoke-test.sh
```

The Smoke test workflow runs it on every pull request and every push to `main`, then stops the API and the worker and checks
that both exit with 0 (the graceful shutdown of ADR 0017).

Mutation testing is described in [mutation-testing.md](mutation-testing.md).
