# SamoBot

SamoBot is a polite web crawler that turns web pages into clean Markdown for AI agents (see
[ADR 0019](docs/adr/0019-clean-content-for-agents.md)). An agent asks for a URL, gets an id back at once, checks the progress
and then reads the content a few pages at a time. The same three operations are an HTTP API and an MCP server.

SamoBot obeys robots.txt and the directives of each page, paces every host by how fast it answers, and refuses to connect to
private addresses. PostgreSQL is the only store and the only queue: the jobs, the frontier and the Markdown all live in one
database, and a crawl is deleted after `Crawler:RetentionDays` (7).

| Scope | What it does |
|---|---|
| `page` (default) | Fetches one URL, follows its redirects, and keeps it as Markdown. |
| `site` | Seeds from the sitemaps of the host, then follows links on that host, up to `maxPages` (100, at most 5,000) and `maxDepth` (5, at most 10). |

```
 Agent --- REST /v1/crawls ---+
 Agent --- MCP  /mcp ---------+--> Core.Api ---> PostgreSQL <--- Core.Worker
 Person -- Dashboard.Web -----> Dashboard.Api      (jobs, URLs,     seeding loop (sitemaps)
            (Google sign-in)    --- REST, key --+   pages, hosts,   crawl loop (fetch, robots, Markdown)
                                                    robots.txt)     completion loop, retention loop
```

The dashboard is a separate client: it reaches the core only through the core API ([ADR 0020](docs/adr/0020-dashboard-as-a-client-of-the-core.md)).

## How to run

```bash
cp .env.example .env
openssl rand -hex 32   # put the output in .env as SAMOBOT_API_KEY
docker compose up --build
```

The core API is on port 5080 and the dashboard on http://localhost:8081. Signing in to the dashboard needs a Google OAuth
web client: set `GOOGLE_CLIENT_ID` and `AUTH_ALLOWED_EMAILS` (or `AUTH_ALLOWED_DOMAINS`) in `.env`, and add
`http://localhost:8081` to the client's authorised JavaScript origins. An older database from before ADR 0019 must be dropped first (`docker compose down -v`): the
migration refuses to run on the old schema.

Start a crawl, poll it, then read its content:

```bash
curl -H "X-Api-Key: $SAMOBOT_API_KEY" -H 'Content-Type: application/json' \
  -d '{"conversationId":"7f6d0c1e-2b1a-4c55-9d8e-0c6b1c7a2f10","url":"https://example.com/"}' http://localhost:5080/v1/crawls
curl -H "X-Api-Key: $SAMOBOT_API_KEY" http://localhost:5080/v1/crawls/{id}
curl -H "X-Api-Key: $SAMOBOT_API_KEY" http://localhost:5080/v1/crawls/{id}/content
```

The id is idempotent: the same `conversationId` and URL return the same crawl, and another conversation crawls the URL again.
See [docs/api-contract.md](docs/api-contract.md).

### MCP

The API serves MCP over streamable HTTP at `/mcp`, with the tools `start_crawl`, `get_crawl_status` and `get_crawl_content`.
Send the API key as `Authorization: Bearer <key>` (or `X-Api-Key`). For Claude Code:

```bash
claude mcp add --transport http samobot http://localhost:5080/mcp --header "Authorization: Bearer $SAMOBOT_API_KEY"
```

## Interesting parts

### The claim pattern

Every loop of the worker does the same three steps: claim rows with a lease, do the work, record one result in one
transaction. A crawl claim takes at most one due URL for each host and locks the host row, and that row also holds the time of
the next allowed request. A worker that dies leaves only a lease, and when the lease ends the next claim takes the row again.
This is why PostgreSQL can be the only queue. See [the claim pattern](docs/architecture.md#the-claim-pattern),
[ADR 0004](docs/adr/0004-frontier-pacing-and-politeness.md) and [ADR 0010](docs/adr/0010-postgres-schema-and-sql.md).

### SSRF and DNS rebinding defence

Checking the URL text is not enough, because a public name can resolve to a private address and a redirect can point at one.
So the check runs at connect time: `SafeConnect` resolves the host, drops every address that `IpAddressPolicy` denies (private,
loopback, link-local and metadata, CGNAT, and IPv6 forms that carry such an IPv4 address) and connects to an allowed one by IP.
The request URL is not rewritten, so the Host header and the TLS server name stay the host name, and cached addresses are
checked again on every use. See [network safety](docs/architecture.md#network-safety-ssrf) and [ADR 0002](docs/adr/0002-network-safety.md).

### Adaptive politeness

The robots.txt Crawl-delay, or 1 s, is the minimum delay between two requests to a host. After each fetch `PolitenessPolicy`
sets the next delay: the larger of the base delay and 5 times the moving average of the response time, doubled for each
failure in a row, capped at `Crawler:MaxAdaptiveDelaySeconds`, and never shorter than the `Retry-After` of a 429 or 503. A claim holds the host for the longest possible fetch, so a slow server never gets a second
concurrent request. Completing the URL releases the hold in the same transaction. See
[politeness](docs/architecture.md#politeness-adaptive-delay) and [ADR 0004](docs/adr/0004-frontier-pacing-and-politeness.md).

### Crawl directives

robots.txt is always obeyed, and no job or setting turns it off. Meta robots tags, the X-Robots-Tag header, canonical links,
meta refresh, `<base href>` and `rel="nofollow"`, `"sponsored"` and `"ugc"` are all decided in one place,
`src/SamoBot.Core/Directives`, which produces a `PagePolicy` for each page. The strictest value wins when sources disagree.
Support for a new directive is one class registered in `AddCrawlDirectives`. See
[crawl directives](docs/architecture.md#crawl-directives-what-sites-allow) and [ADR 0005](docs/adr/0005-crawl-directives.md).

## Projects

The crawler: `SamoBot.Core` (domain, use cases, port interfaces, no I/O packages), `SamoBot.Core.Adapters` (PostgreSQL, HTTP,
HTML and Markdown), `SamoBot.Core.Worker`, `SamoBot.Core.Api` (REST and MCP), `SamoBot.Core.Migrations`,
`SamoBot.Core.Contracts` (the API's request and response types and a typed client) and `SamoBot.Core.Tests`.

The dashboard: `SamoBot.Dashboard.Api` (Google sign-in, forwards to the core API), `SamoBot.Dashboard.Web` (React) and
`SamoBot.Dashboard.Tests`.

Shared: `SamoBot.Hosting` (health probes, forwarded headers) and `SamoBot.Analyzers` (the no-comments analyzer).

The compiler enforces the dependency rules: `SamoBot.Core` references no project, and the dashboard references only
`SamoBot.Core.Contracts` and `SamoBot.Hosting`.

## Quality gates

The build fails when a method or function breaks the analyzer limits: complexity, length, parameters,
nesting and file size (see [the limits](docs/architecture.md#limits-the-build-enforces-them)). Source files have no comments.
Decisions live in ADRs ([ADR 0001](docs/adr/0001-decisions-live-in-adrs-not-comments.md)), and a baseline that may only shrink
keeps it that way. Stryker.NET mutation testing checks the tests of `SamoBot.Core` and fails below a score of 75 %
([mutation testing](docs/mutation-testing.md)).

## Documentation

- [docs/operations.md](docs/operations.md): running, configuration, security settings and tests
- [docs/architecture.md](docs/architecture.md): how the crawler works and the limits the build enforces
- [docs/api-contract.md](docs/api-contract.md): the HTTP API and the MCP tools
- [docs/adr/](docs/adr/README.md): the architecture decision records
- [docs/mutation-testing.md](docs/mutation-testing.md): mutation testing with Stryker.NET
