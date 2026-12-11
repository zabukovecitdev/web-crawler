# 0019. Clean content for agents: the scope of SamoBot

Status: Accepted (2026-12). Being carried out in steps; each step updates the records it touches.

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

**Order.** The removal comes first, in separate pull requests, because each one shrinks every later diff:

1. This record, and the dashboard with its sign-in.
2. Live updates, search and analytics.
3. The browsing API and the job actions.
4. The new schema (`CrawlJobs`, `FrontierUrls`, `Pages`, `Hosts`, `RobotsTxt`).
5. Fetch, policy and cleaning in one crawl step; Markdown stored in PostgreSQL; no object storage.
6. The idempotent `/v1` REST API.
7. MCP in the API process (Streamable HTTP at `/mcp`).
8. Sitemap seeding as a step of a site crawl.
9. Retention, the active-job cap, and the documentation.

## Consequences

- The records about removed parts say so in their status: ADR 0015 is superseded now; ADR 0007 and ADR 0018 are superseded once
  their code is gone; ADR 0016 was never built and is superseded.
- Until step 6 the old `/api/v1` endpoints keep working, so the smoke test and scripts keep passing between steps.
- Compose loses the `frontend` service in step 1, Meilisearch in step 2, RustFS in step 5 and Chrome in step 9.
