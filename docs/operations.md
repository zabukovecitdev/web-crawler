# Operations

How to run, configure and secure SamoBot. The design behind it is in [architecture.md](architecture.md), and the reasons are
in the [ADRs](adr/README.md).

## Run with Docker Compose

```bash
cp .env.example .env
openssl rand -hex 32   # put the output in .env as DASHBOARD_API_KEY
docker compose up --build
```

This starts PostgreSQL, RustFS (S3 storage, console at http://localhost:9001/rustfs/console/), Meilisearch, the migrations, the
worker, the API (port 5080) and the dashboard (http://localhost:8081).

| Service (`compose.yaml`) | Published on | Notes |
|---|---|---|
| `frontend` | `127.0.0.1:8081` | nginx with the built dashboard, forwards `/api` and `/hubs` to the API |
| `api` | `127.0.0.1:5080` | REST under `/api/v1`, SignalR hub `/hubs/crawl-job` |
| `postgres` | `127.0.0.1:5432` | PostgreSQL 16, database, user and default password `samobot` |
| `rustfs` | `127.0.0.1:9000`, `127.0.0.1:9001` | S3 API and console |
| `meilisearch` | `127.0.0.1:7700` | Meilisearch v1.11 |
| `migrations` | | Runs once; the worker and the API start after it succeeds |
| `worker` | | The crawl, parse, index, job completion, sitemap and sitemap seeding loops |
| `chrome` | | Only with the profile `js` (see [JavaScript rendering](#javascript-rendering)) |

Scripts send the key in the header `X-Api-Key`. The [MCP server](../src/SamoBot.Mcp/README.md) does not call the API: it reads
Meilisearch directly and needs no API key. The dashboard is in `src/frontend/`. The page screen has a
Markdown tab: `GET /api/v1/pages/{id}/markdown` turns the stored HTML into clean Markdown (headings, text, lists, tables, links,
images) on demand, for reading or as input for an LLM.

## Environment variables

Compose reads `.env` next to `compose.yaml` (copy `.env.example`).

| Variable | Default | Sets |
|---|---|---|
| `DASHBOARD_API_KEY` | none, required | `DashboardApi:Key` of the API (see [API key](#api-key)) |
| `POSTGRES_PASSWORD` | `samobot` | The PostgreSQL password and the connection strings. Avoid `;`, `=` and spaces in it. |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | `minioadmin` | RustFS credentials and `MinIO:AccessKey`, `MinIO:SecretKey` |
| `MEILI_MASTER_KEY` | `masterKey` | Meilisearch master key and `Meilisearch:ApiKey` |
| `GOOGLE_CLIENT_ID` | empty | `Google:ClientId`, and the dashboard build (see [Google sign-in](#dashboard-sign-in-google)) |
| `AUTH_ALLOWED_EMAILS`, `AUTH_ALLOWED_DOMAINS` | empty | `Auth:AllowedEmailsCsv`, `Auth:AllowedDomainsCsv` |
| `CORS_ORIGIN` | `http://localhost:5173` | `Cors:Origins:0` |
| `AUTH_ALLOW_INSECURE_COOKIE` | `true` | `Auth:AllowInsecureCookie` (see [Cookie](#cookie)) |
| `CHROME_RENDERING_ENABLED` | `false` | `ChromeRendering:Enabled` of the worker |
| `CRAWLER_MAX_URLS_PER_JOB` | `50000` | `Crawler:MaxUrlsPerJob` (see [Crawl modes](#crawl-modes)) |

## Crawl modes

`POST /api/v1/crawls` starts a crawl with a mode, which is a partly locked preset of the settings every crawl has; see
[ADR 0018](adr/0018-crawl-modes.md), which also lists how to add a setting. The presets come from `Crawler:Modes`. `page`, `site`
and `spider` are built in. Each entry of the section is a mode:

| Field | Meaning |
|---|---|
| `Title`, `Line` | The text of the picker of the dashboard (the name of the mode is shown without a `Title`) |
| `Defaults` | The settings of the crawl, below |
| `Overridable` | The names of the settings a request may replace: `maxDepth`, `linkLimit` (the `MaxUrls`), `followExternalLinks`. Anything not listed is locked |

The fields of `Defaults`:

| Field | Default | Meaning |
|---|---|---|
| `MaxDepth` | none | Link levels below the seed, `0` is the seed alone, none is unlimited |
| `MaxUrls` | none | URLs the crawl may store; none means all, up to `Crawler:MaxUrlsPerJob` |
| `MaxRedirects` | `5` | Redirects followed one after the other |
| `FollowExternalLinks` | `false` | Follow links out to other hosts |
| `SeedFromSitemap` | `false` | Seed from the sitemaps of the hosts |
| `RedirectScope` | `SameHost` | `SameHost`, `WwwVariant` or `AnyHost`: where a redirect of a seed may lead |
| `Result` | `Progress` | `Page` shows the one page as the result of the crawl (use it with a `MaxDepth` of 0), `Progress` shows counts |

A new mode needs no code. This adds `docs`, a crawl of one site to depth 2, seeded from its sitemap, up to 100 pages, where a
request may change the depth (`appsettings.json` of the API and the worker, or environment variables such as
`Crawler__Modes__docs__Defaults__MaxDepth=2` and `Crawler__Modes__docs__Overridable__0=maxDepth`):

```json
{
  "Crawler": {
    "Modes": {
      "docs": {
        "Title": "Documentation",
        "Line": "Crawl a documentation site from its sitemap.",
        "Defaults": { "MaxDepth": 2, "MaxUrls": 100, "SeedFromSitemap": true, "RedirectScope": "WwwVariant" },
        "Overridable": ["maxDepth"]
      }
    }
  }
}
```

`{ "mode": "docs", "url": "https://example.com/" }` then starts it, and the dashboard lists it. Mode names are lower-case slugs of
1 to 64 characters (`custom` is reserved), matched without regard to case. An entry of the configuration is merged into the
built-in mode of the same name: set only the fields you want to change, and the others keep their built-in value. The names of
`Overridable` are added to the built-in ones, so a built-in mode cannot be locked further. A request may replace only the settings
a mode lists in `Overridable`; any other override is answered with a `400` that names the field.

The API and the worker check the modes when they start and refuse to start with a message that names the entry of a mode with a
bad name, a number out of range, an undefined `RedirectScope` or `Result`, or an unknown name in `Overridable`.

The limits of the server are in `Crawler`:

| Setting | Default | Meaning |
|---|---|---|
| `MaxUrlsPerJob` | `50000` | The ceiling of the URL limit of every crawl, also of the presets of the configuration and of `POST /api/v1/crawl-jobs`. A crawl without a limit gets it. Environment variable `Crawler__MaxUrlsPerJob`, `CRAWLER_MAX_URLS_PER_JOB` in `.env` |
| `MaxLinkLimit` | `10000` | The largest `linkLimit` of a request |
| `MaxDepth` | `10` | The largest `maxDepth` of a request, and of a preset |

The API reads the limits and the modes when it creates the job, so set them on the `api` service; `compose.yaml` passes
`Crawler__MaxUrlsPerJob` to the `api` and the `worker` (the worker validates the modes of its own configuration too).
The settings are stored on the job, so changing a mode or a limit affects new crawls only.

### Sitemap seeding and the upgrade to the crawl modes

A crawl with `SeedFromSitemap` (the `site` mode, and any mode of yours that sets it) waits for the sitemaps of its hosts. The
`SiteSeedBatchHandler` loop of the worker does that every second: it requests a sitemap walk for each host the crawl still waits
for, and adds the sitemap URLs once every host is read, up to the URL limit of the crawl. It seeds one host at a time in chunks of
5,000 URLs, with a progress row per job and host (`JobSeedHosts`). The API takes no part, so a worker must be running for such a
crawl to leave `discovering`. A sitemap that was read within 24 hours is reused; a host whose walk gave up
counts as having no sitemap. See [ADR 0008](adr/0008-sitemaps.md).

Migration `031_AddCrawlModes` drops the old `MaxDepth` and `MaxUrls` columns of `CrawlJobs`, which a worker of the previous version
still reads. **Stop the workers before migrating** (`docker compose stop worker`, run the migrations, start the new worker). The
API of the previous version cannot create crawls after it. Migration `032_AddSitemapUrlsHostIdIndex` builds an index
`CONCURRENTLY`, so crawling continues while it runs. A database that ran an earlier build of 031, 032 or 033 from the branch of
this feature needs a reset (ADR 0018, Migration).

## Security settings

### API key

`DASHBOARD_API_KEY` is required. In Production (the Docker images) the API refuses to start when the key is shorter than 32
characters or a placeholder such as `change-me`; an existing deployment with a short key must be changed.

### Ports

Compose binds every published port (PostgreSQL, RustFS, Meilisearch, the API) to `127.0.0.1`. The database, storage and search
credentials default to development values; set `POSTGRES_PASSWORD`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` and `MEILI_MASTER_KEY` in
`.env` before publishing on another interface, and then only behind a firewall.

### Cookie

Compose serves plain http on localhost, so `AUTH_ALLOW_INSECURE_COOKIE` defaults to `true` (the session cookie is sent without
`Secure`). Set it to `false` behind HTTPS. Outside Development without this flag the cookie is always `Secure`.

### Allowlist changes

The allowlist is checked on every request, so removing an account signs it out on its next call. `appsettings.json` changes are
picked up at once; environment variables (compose) are read once, so restart the `api` container after editing
`AUTH_ALLOWED_EMAILS` or `AUTH_ALLOWED_DOMAINS`. A session also ends 24 hours after sign-in.

### Rate limits

Token buckets in the API (`Hosting/RateLimitingExtensions.cs`, section `RateLimiting`), answering `429` with `Retry-After`.

| Setting (`RateLimiting:`) | Default | Applies to |
|---|---|---|
| `UserPermitsPerMinute` | 300 | Each signed-in user. The deprecated `PermitsPerMinute` is still read when this one is not set, and logs a warning at startup. |
| `AnonymousPermitsPerMinute` | 120 | Each anonymous client address |
| `SignInPermitsPerMinute` | 10 | `POST /api/v1/auth/google` |
| `ApiKeyFailuresPerMinute` | 10 | An `X-Api-Key` that does not match |

A bucket holds a burst (a fifth of the per-minute rate, at least 3) and refills steadily. The limiter runs after authentication
and before authorization, so unauthenticated calls to protected endpoints are counted too. The hub is limited like any path;
that counts the requests that open a connection, not the messages inside it.

The API reads the client address and scheme from `X-Forwarded-For` and `X-Forwarded-Proto` only from the networks in
`ForwardedHeaders:KnownProxies` and `ForwardedHeaders:KnownNetworks` (compose trusts the private ranges); otherwise every client
behind a proxy would share one bucket. The dashboard's nginx does the same one step earlier: it takes the client from
`X-Forwarded-For` when the proxy in front of it is on a private network (`set_real_ip_from` in `nginx.conf`; add the ranges of a
CDN or a cloud load balancer there and in `ForwardedHeaders`) and sends the address and scheme on. Never publish the dashboard or
API port to the internet directly, since a direct client could forge these headers.

Nothing in nginx limits requests or connections: this limiter is the only one, and it does not cap concurrent hub connections.
Counters are in memory, so limits are per API instance.

## Dashboard

### Dashboard container

nginx serves the built dashboard and forwards `/api` and `/hubs` to the API, so the browser sees one origin and needs no CORS.
Vite builds `GOOGLE_CLIENT_ID` into the bundle: rebuild the image (`docker compose up --build frontend`) after you change it, and
add `http://localhost:8081` to the authorised JavaScript origins of the Google client. The container has no API-key sign-in; use
the Vite dev server for that (see [Dashboard without Google sign-in](#dashboard-without-google-sign-in-local-development)).

### Dashboard in dev

The API listens on http://localhost:5080 with both `dotnet run` and compose. With `dotnet run` it allows the origins in
`appsettings.Development.json`; with compose it allows `CORS_ORIGIN`.

### Dashboard sign-in (Google)

The dashboard signs in with Google and the API issues a cookie session (`samobot.session`: HttpOnly, SameSite=Lax, 8 hours
sliding and at most 24 hours from sign-in, Secure outside Development unless `AUTH_ALLOW_INSECURE_COOKIE=true`).
Set these in `.env`:

| Variable | Meaning |
| --- | --- |
| `GOOGLE_CLIENT_ID` | OAuth client ID (Web application). The dashboard origin must be an authorised JavaScript origin. |
| `AUTH_ALLOWED_EMAILS` | Comma-separated emails that may sign in. |
| `AUTH_ALLOWED_DOMAINS` | Comma-separated domains (matched against the verified `hd` claim or the email domain). |
| `CORS_ORIGIN` | Dashboard origin, default `http://localhost:5173`. |

Both lists empty means nobody can sign in (the API logs a warning at startup; the API key still works). Config keys:
`Google:ClientId`, `Auth:AllowedEmails`, `Auth:AllowedDomains`.
`http://localhost:5173` talking to `http://localhost:5080` is same-site (ports do not matter), so the Lax cookie works in dev over
plain http.
Frontend contract: `fetch(..., { credentials: 'include' })`; send `X-Requested-With: samobot` on every POST/PUT/PATCH/DELETE
(cookie sessions only; `/auth/google` is exempt); SignalR uses the same cookie. Unauthenticated calls return 401, never a redirect.

### Dashboard without Google sign-in (local development)

Until a Google client ID is set, the Vite dev server can sign every request in with the API key. The key stays in the dev server
(no `VITE_` prefix), so it is never sent to the browser or built into `dist/`. Do not use this outside your own machine: anyone
who can open the dev server acts as the API key user.

```bash
docker compose up --build                 # API on http://localhost:5080
cd src/frontend
cp .env.example .env.local
# in .env.local: VITE_API_BASE=   (empty)   DEV_API_TARGET=http://localhost:5080   DEV_API_KEY=<DASHBOARD_API_KEY from ../../.env>
npm ci && npm run dev                     # http://localhost:5173
```

The dashboard then shows the user "Dashboard". Signing out only shows the sign-in page; reload to come back.
Once `GOOGLE_CLIENT_ID` and an allowlist are set, remove `DEV_API_KEY` and set `VITE_API_BASE=http://localhost:5080`.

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

`deploy/k8s` deploys the worker and the API from the images that CI publishes to GHCR, tagged with the commit SHA. PostgreSQL,
the S3 storage and Meilisearch are not part of it: point the connection settings at your own. The dashboard image is not
published yet, and JavaScript rendering (Chrome) is not set up.

```bash
cp deploy/k8s/samobot.env.example samobot.env      # fill in the real values; never commit it
kubectl create secret generic samobot --from-env-file=samobot.env
kubectl create -k deploy/k8s/migrations            # a new Job each time (generateName); wait for it to complete
kubectl apply -k deploy/k8s
```

To deploy another commit, change `newTag` in both `kustomization.yaml` files, or run
`kustomize edit set image samobot-worker=ghcr.io/zabukovecitdev/web-crawler/samobot-worker:<sha>` (and the same for the API and the
migrations). Any setting from the Compose table above can go into the `samobot` secret, with `__` for `:`.

| Workload | Grace period | preStop | Why |
|---|---|---|---|
| `samobot-api` | 35 s | `sleep` 5 s | Endpoints stop sending traffic before the API stops accepting it |
| `samobot-worker` | 30 s | none | No Service sends it traffic, so a sleep would only shorten the batch's 20 s to finish |

The `sleep` action needs Kubernetes 1.30 or later. The reasons and the probe timings are in
[ADR 0017](adr/0017-health-probes-and-shutdown.md).

## Swagger

Swagger is served only in Development (`dotnet run`).

## Tests

```bash
dotnet build SamoBot.sln -warnaserror
dotnet test src/SamoBot.Tests --filter "Category!=Integration"
dotnet test src/SamoBot.Tests --filter "Category=Integration"   # needs Docker
```

`scripts/smoke-test.sh` checks a running stack end to end: the API probes, the API key, a crawl of one public page
(`https://example.com/` by default, `SMOKE_URL` and `SMOKE_QUERY` change it), search, the stored page and its Markdown, the three crawl modes
through `POST /api/v1/crawls` (the whole site check asserts that the crawl completes and was seeded, not what the sitemap holds;
the spider check crawls `SMOKE_SPIDER_URL`, an IANA page, with a link limit of 3 and asserts the limit), and the dashboard with its `/api` proxy. It needs internet access and `DASHBOARD_API_KEY` from `.env`:

```bash
docker compose up -d --build
set -a; . ./.env; set +a
scripts/smoke-test.sh
```

The Smoke test workflow runs it on every pull request and every push to `main`, then stops the API and the worker and checks
that both exit with 0 (the graceful shutdown of ADR 0017).

Mutation testing is described in [mutation-testing.md](mutation-testing.md).
