# API contract

The C# records in `SamoBot.Core.Contracts` serialize as camelCase, ISO 8601 dates. The REST API and the MCP tools return the same
shapes, because both call `CrawlService` and map with `CrawlMapper` (ADR 0012, ADR 0019). `CoreApiClient` in the same project is a
typed .NET client for the REST API; the dashboard uses it (ADR 0020).

Auth: every endpoint and the MCP server need the API key, as the header `X-Api-Key` or as `Authorization: Bearer <key>`.
Without a valid key the answer is `401`. Errors are `ProblemDetails`.

Rate limits (token buckets): 300 requests per minute per authenticated client (`RateLimiting:UserPermitsPerMinute`), 120 per
anonymous address, 10 per minute for a key that does not match. Over a limit the answer is `429` with `Retry-After` (seconds).

## REST

| Method and path | Request | Response |
|---|---|---|
| `POST /v1/crawls` | `{ conversationId, url, scope?, maxPages?, maxDepth? }` | `202 CrawlDto` with `Location` for a new crawl; `200 CrawlDto` with `Idempotent-Replayed: true` and `Location` when the same `conversationId` and URL already have a crawl with the same options; `422` with the existing crawl in `crawl` when they have one with other options; `400 ValidationProblemDetails` with every problem by field (`conversationId`, `url`, `scope`, `maxPages`, `maxDepth`); `429` when the key already runs `Crawler:MaxActiveJobsPerClient` (5) crawls |
| `GET /v1/crawls?cursor&limit` | | `200 { items: CrawlSummaryDto[], nextCursor }`, the key's crawls newest first; `limit` 1 to 100 (default 20); `nextCursor` is `null` on the last page; `400` for a cursor this API did not return |
| `GET /v1/crawls/{id}` | | `200 CrawlDto`, with `Retry-After: 2` while `done` is false; `404` for an unknown or expired id |
| `GET /v1/crawls/{id}/content?cursor&limit&url&maxChars` | | `200 ContentDto`; `400` for a cursor this API did not return; `404` for an unknown id |
| `DELETE /v1/crawls/{id}` | | `200 CrawlDto` (cancelled, or unchanged when it was already done); `404` for an unknown id |

### Starting a crawl

- `conversationId`: required, 1 to 128 characters of letters, digits, `.`, `_`, `:` or `-`. Use a UUID per conversation.
- `url`: an absolute `http` or `https` URL that is not a local or private host. It is normalized (case, default port, fragment,
  tracking parameters) before it is used.
- `scope`: `page` (default) or `site`. A page crawl fetches only the URL and its redirects; `maxPages` and `maxDepth` are
  ignored. A site crawl reads the sitemaps of the host first, then follows links on that host (and on its `www.` variant when
  the URL redirects there).
- `maxPages`: site only, 1 to `Crawler:MaxPagesPerJob` (5,000), default `Crawler:DefaultSitePages` (100). It caps the URLs the
  crawl discovers, so it is also the most pages it fetches.
- `maxDepth`: site only, 0 to `Crawler:MaxDepth` (10), default `Crawler:DefaultSiteDepth` (5). Sitemap URLs are at depth 1.

**Idempotency.** The key is the SHA-256 of the conversation id and the normalized URL. The options are not part of it. A crawl
that failed or was cancelled does not hold its key: the same request starts a new crawl.

### CrawlDto

`{ id, status, done, conversationId, url, scope, maxPages, maxDepth, progress, error, createdAt, startedAt, completedAt,
expiresAt, links: { self, content } }`

- `status`: `seeding` (a site crawl reading its sitemaps), `running`, `completed`, `failed` or `cancelled`. `done` is true for
  the last three.
- `progress`: `{ discovered, queued, fetched, pages, failed, excluded, excludedBy }`. `pages` is the number of pages with
  content. `excludedBy` counts the URLs left out by reason: `robots`, `blocked-address`, `redirect-rejected`, `noindex`,
  `noarchive`, `canonical-elsewhere`, `not-text` or `empty`. `failed` counts URLs that ended with an HTTP error or after
  `5` failed attempts.
- `failed` is the status of a crawl that finished without a single page. `error` then says why in one sentence (for example
  "robots.txt does not allow SamoBot to fetch this page."). It is `null` otherwise.
- `expiresAt`: the crawl and its content are deleted then (`Crawler:RetentionDays`, 7).

### CrawlSummaryDto

`{ id, status, done, conversationId, url, scope, maxPages, maxDepth, error, createdAt, completedAt, links }`: a `CrawlDto`
without progress, so a list costs one query. `error` is the stored reason of a failure, if any; `GET /v1/crawls/{id}` explains it
in a sentence.

### Content

`ContentDto` is `{ id, status, done, pages, items, nextCursor }`, `items` being
`{ url, canonicalUrl, title, description, language, statusCode, fetchedAt, contentHash, truncated, markdown }`.

- Pages come in the order they were stored. `limit` is 1 to 100 (default 20). Pass `nextCursor` as `cursor` to read on.
  `nextCursor` is `null` only when the crawl is done and every page has been read; while a crawl runs, a cursor is always
  returned, so a client can come back for the pages stored later.
- A response holds at most about 4 MB of Markdown, and always at least one page.
- `maxChars` trims the Markdown of each page; a trimmed page has `truncated: true`. `truncated` is also true when the fetch
  stopped at the 5 MB body cap.
- `url` returns only the page with that URL (normalized like `POST`), or no item; the cursor is `null` then.
- `contentHash` is the SHA-256 of the Markdown, so a client can skip duplicates.
- HTML is converted to Markdown (headings, text, lists, tables, links and images with absolute URLs; no scripts, styles or
  navigation). A body served as Markdown or plain text is kept as it is.

## MCP

The API serves MCP over Streamable HTTP, stateless, at `/mcp`, with the same key. The tools:

| Tool | Arguments | Returns |
|---|---|---|
| `start_crawl` | `conversationId`, `url`, `scope?`, `maxPages?`, `maxDepth?` | `CrawlDto`; a replay returns the same crawl. A conflict, too many active crawls or an invalid request is a tool error with the reason |
| `get_crawl_status` | `id`, `waitSeconds?` (0 to 25) | `CrawlDto`; waits up to `waitSeconds` for the crawl to finish |
| `get_crawl_content` | `id`, `cursor?`, `limit?` (default 5), `url?`, `maxChars?` (default 200,000) | `ContentDto` |

An unknown id or a foreign cursor is a tool error.
