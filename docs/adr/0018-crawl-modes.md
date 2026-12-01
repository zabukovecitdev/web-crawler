# 0018. Crawl modes

Status: Proposed (accepted when the smoke test and the docs of the last work package merge, issue #69)

## Context

A crawl job has many settings (seed URLs, allowed hosts, maximum depth, maximum URLs). A person who wants one page as Markdown, or
a whole site indexed, must know them all. Three intents cover what people ask for, so a crawl starts with one choice: a mode.

## Decision

**Three modes** (`CrawlMode`, `CrawlModeRules` in `Core/Domain`). The rules are one pure function. `CrawlJob.Create` applies them
and nothing else decides a limit.

| Mode | For | Follows links | MaxDepth | MaxUrls | FollowExternalLinks |
|---|---|---|---|---|---|
| `Page` | one URL as Markdown | no | 0 | 6 (the URL and 5 redirects) | false |
| `Site` | every page of one host | same host | none | `Crawler:SiteModeMaxUrls` (50,000) | false |
| `Spider` | exploring outward | same host and other hosts | `maxDepth` (3, at most 10) | `linkLimit` (500, at most 10,000) | true |

- **Site follows same-host links as well as sitemap URLs.** A site without a sitemap still gets crawled.
- **Site seeds from the sitemaps** (`SiteSeeder`, `PostgresSiteSeedStore`). Starting a Site job requests a sitemap walk of its host
  (`ISitemapStore.RequestRefresh`, an upsert that the next loop run claims; a walk already running is left alone). When the host's
  sitemaps were read less than 24 hours ago, the job is seeded at once. After `SitemapRefresher` completes a host, every running
  Site job on that host with `SitemapSeededAt` NULL gets the sitemap URLs as depth-0 URLs, in chunks of 5,000 through
  `NewUrlInserter` (the cap still applies), and `SitemapSeededAt` and `SitemapUrlCount` are set in the same transaction. A host
  with no sitemap seeds 0 URLs, and so does a host whose walk used all `SitemapBatchHandler.MaxAttempts` (found by the loop when it
  has nothing to claim), so a Site job never waits for ever. `CompleteSql` does not complete a Site job that is not seeded.
- **Spider follows links to other hosts.** Same-host and other-host links count against one link limit. Politeness, robots.txt
  and the connect-time address check (ADR 0002) apply per host as before, so a link to `http://10.0.0.1/` ends as `blocked-address`.
- **Page follows a redirect to another host** (for example `http://site` to `https://www.site`), but only a redirect: depth 0, at
  most 5 hops. It follows no link. Site adds the host its seed redirects to, but only when that host is the `www.` variant of
  the redirecting host, so an apex to `www` redirect does not end the crawl at one page and a redirect elsewhere never widens the scope.
- **robots.txt is obeyed in every mode** (ADR 0005). Page reports "robots.txt disallows this page" instead of fetching.
- **Existing jobs become `Spider` with `FollowExternalLinks = false`**, which is how they behave. `POST /api/v1/crawl-jobs`
  stays and creates such jobs.

**Token.** `CrawlJobs.Token` is a UUID, unique, set when the job is created. It is not guessable and does not reveal how many
jobs exist. The dashboard keeps its numeric routes, and the status response carries both.

**API** (`CrawlsController`, `CrawlStatusService`; see `docs/api-contract.md`).
- `POST /api/v1/crawls` answers `202` with the token and a `Location` header. `linkLimit` and `maxDepth` belong to `spider` only.
- `GET /api/v1/crawls/{token}` always answers `200` (never `202`), with `Retry-After: 2` while the crawl is not done, and `404` for
  an unknown token. A client has one code path.
- Status words: `queued`, `discovering` (Site only, while its sitemaps are read), `running`, `completed`, `failed`,
  `cancelled`. A Page crawl that completes with no stored page is `failed`, and `error` holds the reason in one sentence.

## Alternatives considered

- One generic form with every setting: it keeps the three intents hidden behind eight fields.
- A sitemap-only mode: a site without a sitemap would not be crawled, and a sitemap lists less than the site links to.
- A sequential job id as the public handle: guessable, and it exposes the job count.

## Consequences

- `Spider` is the only mode with a user limit. A server cap protects `Site`.
- The Page rule `MaxUrls = 6` is the redirect limit: a longer chain stops, and the crawl fails.
