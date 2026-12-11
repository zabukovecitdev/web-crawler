# 0019. Clean content for agents: the scope of SamoBot

Status: Accepted and carried out (2026-12). Amended by [ADR 0020](0020-dashboard-as-a-client-of-the-core.md): the dashboard is
back as separate projects that use only the core API.

## Context

SamoBot grew a dashboard, Google sign-in, live updates, a search index, analytics, a link explorer, crawl modes, object storage
and a set of job actions. Its users are AI agents and scripts, and what they need is one thing: clean, readable content of a URL
or a site, fetched politely and safely. Everything else costs code, containers and review time without serving that need.

## Decision

**SamoBot turns a URL or a site into clean Markdown for an AI agent, and does nothing else.**

The public surface becomes three operations, offered as REST and as MCP tools over one application service:

| Operation | REST | MCP tool |
|---|---|---|
| Start a crawl | `POST /v1/crawls` | `start_crawl` |
| Check progress | `GET /v1/crawls/{id}` | `get_crawl_status` |
| Read the cleaned content, paged | `GET /v1/crawls/{id}/content` | `get_crawl_content` |

**Idempotency.** The job id is keyed on a hash of the normalized requested URL and a conversation id that the client generates
(`conversationId`, required). The same URL in the same conversation returns the same job id and starts nothing new; another
conversation crawls the URL again. No client identifier is part of the key, so a conversation id must be random (a UUID). The
crawl options are not part of the key: the same key with other options answers `422` with the existing job.

**What stays, unchanged:** robots.txt (always obeyed), the page directives (ADR 0005), crawl delay, adaptive pacing, one request
in flight per host (ADR 0004), the network safety checks (ADR 0002), the deadlines (ADR 0003), the body cap, redirect limits, page
and depth ceilings, the API key and the rate limits (ADR 0009), health probes and graceful shutdown (ADR 0017), and the quality
gates of the build.

**What goes:** the dashboard and everything only it used (browser sign-in, cookies, CSRF, the Origin check, CORS, SignalR and the
event stream), the search index and the search MCP server, analytics, the browsing endpoints (hosts, pages, links, sitemaps,
explain, telemetry), the job actions other than cancel, configurable crawl modes (two fixed scopes, `page` and `site`, replace
them), the link graph, object storage, the separate parse and index stages, the sitemap refresh, and JavaScript rendering.

**Shape.** One worker process runs four loops over PostgreSQL: seeding (a site crawl reads the sitemaps of its host, adds up to
`maxPages` URLs at depth 1, then runs; after three failed attempts it runs with its seed only), crawling (claim, robots.txt,
fetch, policy, Markdown, links, all recorded in one transaction), completion (a running crawl with no URL left to fetch is
`completed`, or `failed` when it stored no page) and retention (crawls past `ExpiresAt` are deleted with their URLs and
pages). Five tables: `CrawlJobs`, `DiscoveredUrls` (the frontier, named as before), `Pages`, `Hosts` and `RobotsTxt`.

The work was done in one pull request rather than nine, because the steps were only useful together.

**Old databases.** The 32 migrations are replaced by one baseline. It refuses to run on a database that holds the old schema,
so an old installation is dropped and created again (`docker compose down -v`). Nothing in the old schema is worth keeping:
crawls expire within days.

## Consequences

- The records about removed parts say so in their status: ADR 0007, 0015, 0016 and 0018 are superseded; ADR 0006, 0008, 0010,
  0011 and 0013 are amended by this record where they describe storage, the sitemap refresh, the old schema, job actions or the
  parse and index loops.
- The old `/api/v1` endpoints are gone; the API is `/v1/crawls` and `/mcp` only.
- Compose runs `postgres`, `migrations`, `api` and `worker`, nothing else.
- A page URL found under several names (a redirect target, a canonical) is stored once per job under the URL that was fetched.
  The content lookup by `url` also matches the canonical URL.
