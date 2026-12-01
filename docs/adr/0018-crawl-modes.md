# 0018. Crawl modes

Status: Accepted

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
- **Site seeds from the sitemaps** (`SiteSeeder`, `PostgresSiteSeedStore`). Starting a Site job only requests a sitemap walk for each
  of its hosts (`ISitemapStore.RequestRefresh`, an upsert that the next loop run claims; a walk already running is left alone, and
  sitemaps read less than 24 hours ago are not walked again). Nothing is seeded inside the HTTP request. One reconciler, run by
  the sitemap worker on every tick (`SiteSeeder.SeedReady`), seeds every running Site job with `SitemapSeededAt` NULL whose allowed
  hosts all have a finished request: `CompletedAt` set by the owner of the lease, or abandoned (`SitemapBatchHandler.MaxAttempts`
  claims used and the lease expired). Each job is seeded in its own transaction: the sitemap URLs of its hosts become depth-0
  URLs in chunks of 5,000 through `NewUrlInserter` (the cap still applies, and reading stops once the cap is reached), and
  `SitemapSeededAt` and `SitemapUrlCount` are set in the same transaction. A crash or a redeploy between a walk and the seeding
  only delays the seeding to the next tick. A host with no sitemap seeds 0 URLs, and so does an abandoned host, so a Site job
  never waits for ever. `CompleteSql` does not complete a Site job that is not seeded.
- **Spider follows links to other hosts.** Same-host and other-host links count against one link limit. Politeness, robots.txt
  and the connect-time address check (ADR 0002) apply per host as before, so a link to `http://10.0.0.1/` ends as `blocked-address`.
- **Page follows a redirect to another host** (for example `http://site` to `https://www.site`), but only a redirect: depth 0, at
  most 5 hops. It follows no link. `Redirected` names the host to allow: any host for Page, only the `www.` variant of the redirecting host
  for Site (a depth-0 seed), none for Spider; the frontier adds it to the job. This narrows the Site rule, which first allowed any
  host a seed redirected to. An apex to `www` redirect does not end the crawl at one page: the alias is allowed, its sitemaps are
  requested and seeding waits for them (an alias added after seeding reopens it). A Site seed that redirects to a different domain
  stops at one page, and the status answers `completed` with the `error` sentence "The URL redirects to another domain, which a site
  crawl does not follow".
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

## Alternatives and open questions

- The UUID token is a convenience, not a security boundary. `GET /api/v1/crawl-jobs` lists the tokens of every job to any signed-in
  user, and `GET /api/v1/crawls/{token}` checks the sign-in, not the owner. Owner checks need a decision on shared crawls first.
- Legacy jobs (created before modes, or by `POST /api/v1/crawl-jobs`) are reported as `spider`, because that is how they behave.
  A `custom` mode that keeps their exact settings was left out.
- The status endpoint is polled (`Retry-After: 2`) while the dashboard also listens to SignalR. One of the two could carry the
  status for both; polling stays because API clients have no hub.

## Consequences

- `Spider` is the only mode with a user limit. A server cap protects `Site`.
- The Page rule `MaxUrls = 6` is the redirect limit: a longer chain stops, and the crawl fails.
