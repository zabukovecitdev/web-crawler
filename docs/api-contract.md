# Dashboard API contract

Source of truth for shapes: `src/frontend/src/types/api.ts`. The C# records in `SamoBot.Api/Contracts` must serialize to exactly those shapes (camelCase, enums as strings, ISO 8601 dates). Change a shape on both sides in the same change (ADR 0012).

Auth: a cookie session (`POST /api/v1/auth/google`). The `X-Api-Key` scheme keeps working for scripts and for the Vite dev server proxy (`DEV_API_KEY`). The MCP server does not call this API; it reads Meilisearch directly. Every endpoint below needs either. Errors: `400` with `ProblemDetails`, `401` when not signed in, `404` when missing.

Transport notes:
- Sessions last at most 24 hours from sign-in and the account is checked against the allowlist on every request, so removing an account signs it out on the next call (`401`).
- Rate limits (token buckets, per signed-in user, otherwise per client address): 300 requests per minute per signed-in user (`RateLimiting:UserPermitsPerMinute`; the deprecated `RateLimiting:PermitsPerMinute` is still read when the new key is not set, and logs a warning at startup), 120 per anonymous address, 10 per minute on `POST /api/v1/auth/google`, 10 per minute for an `X-Api-Key` that does not match. The hub is limited like any path (the requests that open a connection). Over a limit the answer is `429` with `Retry-After` (seconds) and a body with `title`, `status` and `detail`.
- Every cookie-authenticated `POST`, `PUT`, `PATCH` and `DELETE` needs `X-Requested-With: samobot`. That includes the SignalR negotiate request: the client sends the header through the `headers` option of `withUrl`.
- The hub (`/hubs/*`) and `POST /api/v1/auth/google` check the `Origin` header when a browser sends one. It must be the API's own origin or one of `Cors:Origins`, otherwise `403`. Calls without `Origin` (scripts) pass.
- Cross-origin browsers can read the response headers `X-Content-Truncated`, `X-Content-Stored-Bytes` and `X-Content-Cut-At-Crawl` (exposed by CORS). On `GET /pages/{id}/content` and `/markdown`, `X-Content-Truncated: true` means the response holds only the first 2 MB of the stored copy. `X-Content-Cut-At-Crawl: true` means the crawler itself stopped reading that page at its 5 MB cap, so the stored copy lacks the end of the page.

| Method and path | Request | Response |
|---|---|---|
| `POST /api/v1/auth/google` | `GoogleSignInRequest` | `204` and `Set-Cookie`; `403` if the account is not allowed |
| `POST /api/v1/auth/logout` | | `204` |
| `GET /api/v1/me` | | `Me` |
| `GET /api/v1/hosts?query&sort=host\|pages\|failed\|lastCrawl&limit&offset` | | `SitesResponse`; `offset` 0 to 100000 and `query` up to 200 characters, otherwise `400` |
| `GET /api/v1/hosts/{host}` | | `SiteDetail`; `400` when `{host}` is not a plain host (optionally `:port`) |
| `GET /api/v1/hosts/{host}/pages?query&state=all\|ok\|redirect\|error&limit&offset` | | `Page<PageSummary>`; same caps as the hosts list; `400` for an invalid `{host}` |
| `GET /api/v1/hosts/{host}/robots` | | `RobotsDto` (exists today as `RobotsResponse`; same fields) |
| `GET /api/v1/hosts/{host}/sitemaps?limit&offset` | | `SitemapDto` |
| `POST /api/v1/hosts/explain` | `{ url }` | `ExplainDto` |
| `GET /api/v1/pages/{id}` | | `PageDetail` |
| `GET /api/v1/pages/{id}/links?direction=out\|in&limit&offset` | | `Page<PageLinkDto>` = `{ total, items: [{ url, text, internal, noFollow, pageId, statusCode }] }`; `direction` defaults to `out`; `limit` 1 to 200 (default 50), `offset` 0 to 100000; `400` for a bad direction or offset, `404` for an unknown page |
| `GET /api/v1/pages/{id}/content` | | raw stored body, `text/plain`, size-capped (`X-Content-Truncated`), with the size of the whole stored body in `X-Content-Stored-Bytes`, `404` if not stored, `403` (problem details) when the page's policy forbids a stored copy (`noarchive`); sent with `X-Content-Type-Options: nosniff`, `Content-Security-Policy: default-src 'none'; sandbox` and an inline `Content-Disposition` |
| `GET /api/v1/pages/{id}/markdown` | | the stored body converted on demand to clean Markdown (headings, text, lists, tables, links, images; no scripts, styles or navigation; relative URLs made absolute; a body stored as Markdown or plain text is returned unchanged), `text/markdown; charset=utf-8`; `404` if not stored, `403` (problem details) for `noarchive`; same `X-Content-Truncated` (true when the source HTML was cut at the cap), `nosniff`, CSP and inline `Content-Disposition` (`page-{id}.md`) headers as `/content` |
| `GET /api/v1/search?q&host&limit&offset` | | `SearchResponse` (one document per URL, in the Meilisearch index `pages`; the services delete the retired `parsed_documents` index on startup, see ADR 0007) |
| `GET /api/v1/crawl-jobs?limit` | | `CrawlJobDto[]`; every `CrawlJobDto` carries `token` (the UUID of `GET /crawls/{token}`) and `mode` (`Page`, `Site` or `Spider`) |
| `POST /api/v1/crawls` | `{ mode: "page" \| "site" \| "spider", url, useJsRendering?, linkLimit?, maxDepth? }` | `202 CrawlStartedDto` = `{ token, jobId, mode, status: "queued", statusUrl }` with `Location: /api/v1/crawls/{token}`. `linkLimit` (1 to 10000, default 500) and `maxDepth` (1 to 10, default 3) apply to `spider` only and are rejected for the other modes. `400` (problem details) for an invalid URL, an unknown mode or a limit out of range |
| `GET /api/v1/crawls/{token}` | | `200 CrawlStatusDto` always (never `202`), with `Retry-After: 2` while `done` is false; `404` for an unknown token. See below |
| `GET /api/v1/crawl-jobs/{id}` | | `CrawlJobDto` |
| `POST /api/v1/crawl-jobs` | `CreateCrawlJobRequest` | `201 CrawlJobDto` |
| `POST /api/v1/crawl-jobs/{id}/actions` | `{ action: CrawlJobAction }` (`start`, `pause`, `cancel`, `recrawl`, `retry-failed`, `reprocess`) | `204`; `409` with the reason when the action is not allowed. `recrawl` queues every link of the job again, `retry-failed` only the failed and retrying ones; both make a finished job run again. `reprocess` is allowed only for a `Completed` job: the job is `Running` again, URLs whose body was skipped for a type that is stored now are fetched again, and the stored pages are parsed and indexed again (nothing stored is fetched again) |
| `GET /api/v1/crawl-jobs/{id}/pages?limit&offset` | | `{ total, items: JobPage[] }`: the URLs of the job; `limit` 1 to 200 (default 50), `offset` up to 100000, otherwise `400`; `404` for an unknown job |
| `GET /api/v1/crawl-jobs/{id}/links?filter=all\|problems\|notIndexed\|pending\|indexed&query&limit&offset` | | `Page<JobLinkDto>`: each link with its `state`, a `reason` sentence and the status of its steps (`fetch`, `store`, `parse`, `index`) |
| `POST /api/v1/crawl-jobs/{id}/links/{linkId}/recrawl` | | `204`; `409` when the link is in flight, not part of the job, or the job was cancelled |
| `GET /api/v1/crawl-jobs/{id}/progress` | | `CrawlProgress` |
| `GET /api/v1/crawl-jobs/{id}/events?after&limit` | | `CrawlEvent[]`, ascending by `id`. Every event carries its stored `id`, here and on the hub, so a client counts an event once whichever path delivered it. `limit` defaults to 100 (1..500). Without `after`: the newest `limit` events. With `after` (negative counts as 0): events with `id > after`, at most `limit`; the next cursor is the largest `id` returned. |
| `GET /api/v1/analytics/overview?range` | | `AnalyticsOverview` |
| `GET /api/v1/analytics/hosts?range` | | `HostAnalytics[]` |
| `GET /api/v1/analytics/status-codes?range&host` | | `StatusClassCounts` |
| `GET /api/v1/analytics/content-types?range&host` | | `ContentTypeCount[]` |
| `GET /api/v1/analytics/timeseries?range&host&bucket=hour\|day` | | `TimeseriesPoint[]` |

Notes
- Percentiles use `percentile_cont` over `UrlFetches.ResponseTimeMs`. `requests` counts rows of `UrlFetches`; `pages` counts `DiscoveredUrls` rows with a fetch.
- A site's `failed` counts pages whose last fetch was 4xx/5xx or never completed, and disabled URLs with another failure reason; redirects, robots-disallowed and blocked-address URLs are not counted. The sites overview is cached for 30 seconds.
- A site's `status`: `Crawling` if a Running job has its host; `Paused` if its newest job is Paused; `Crawled` if it has fetches; else `Never`.
- robots.txt is always respected. `CreateCrawlJobRequest` has no switch for it, and a `respectRobots` field in a request is ignored.
- `CrawlJobDto.links` (`JobLinkSummary`) counts the links of the job by state and lists why the failed ones failed. A link's state: `Queued`, `Fetching`, `Retrying` (failed, tried again automatically), `Parsing`, `Indexing`, `Indexed`, `NotIndexed` (the site asked: noindex, canonical elsewhere, unavailable_after), `Skipped` (robots.txt, blocked address, redirect, not HTML, empty body) or `Failed`. A recrawled link reads as `Queued` until it is fetched again; its fetch history stays.
- Seed URL rules for `POST /crawl-jobs`: absolute `http` or `https` only; reject loopback, private, link-local and metadata addresses (SSRF).
- `snippet` is plain text plus `<mark>`/`</mark>`; the client must not use `dangerouslySetInnerHTML`.
- Page links (table `Links`, written by the parser in the same transaction that stores the page): every http and https link of a page, internal or external, in scope or not, deduplicated by normalized target (the first anchor wins), at most 2000 for each page; targets longer than 2048 characters are skipped. `PageDetail.parsed.linkCount` and `internalLinkCount` count those rows (internal = same host and port as the page). A re-parse replaces the links of the page. Pages parsed before this feature have no rows until they are parsed again, so their counts are 0 and they list no links. Links come only from parsing, so the `reprocess` action of a completed job fills them for its pages (migration 029 does not reopen finished jobs on its own).
- `PageDetail.foundOn` is `{ pageId, url }` of the page with the earliest stored link to this page (same job, not the page itself), or `null` (seeds, or no link stored yet).
- `GET /pages/{id}/links`: `direction=out` lists the links on the page, ordered by their order of storage; `url` is the target, `text` the anchor (or `null`), `pageId` and `statusCode` describe the target when it is a known page of the same job (else `null`). `direction=in` lists the pages that link to this page, earliest first: `url` is the linking page, `text` its anchor, `internal` whether it is on the same host, `pageId` and `statusCode` the linking page and its latest fetch status. `statusCode` is `null` when the page has no fetch yet.
- `CrawlStatusDto`: `{ token, jobId, mode, url, status, done, createdAt, startedAt, completedAt, counts: { discovered, fetched, stored, indexed, failed, skipped }, limit, sitemap, result, error }`. `status` is `queued`, `discovering`, `running`, `completed`, `failed` or `cancelled`; `done` is true for the last three. `discovering` is `site` only, while its sitemaps are read. `limit` is the `linkLimit` of a `spider`, else `null`. `sitemap` is `site` only: `{ found, urls }` once the sitemaps are read, else `null`. `result` is `page` only, once done: `{ pageId, finalUrl, title, statusCode, indexed, notIndexedReason, markdownUrl, contentUrl }`. `error` is one sentence that says why a crawl failed (a `page` crawl that completes with no stored page is `failed`), else `null`; a cancelled `page` crawl has `error` "The crawl was cancelled.". `counts` count the links of the job: `fetched` is every link whose fetch is over, `stored` the pages that have a stored body.
- `CrawlProgress.delaySource` is `adaptive` when the delay applied after the last fetch is larger than the host's base delay, else `robots.txt` or `default`.
