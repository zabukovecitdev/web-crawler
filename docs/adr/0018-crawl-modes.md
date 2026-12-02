# 0018. Crawl modes

Status: Accepted

## Context

A crawl job has many settings (seed URLs, allowed hosts, maximum depth, maximum URLs). A person who wants one page as Markdown, or
a whole site indexed, must know them all. Three intents cover what people ask for, so a crawl starts with one choice: a mode.

## Decision

**Every crawl is defined by the same generic settings, and a mode is a named preset of them.** The engine (the frontier, the
parser, the seeder, the completion check and the status) reads the settings of the job and never its mode name. The mode is stored
on the job (`CrawlJobs.Mode`) only to show it and to return it from the API. A new mode is a new entry in configuration, with no
code change.

| Setting (`CrawlSettings`) | Meaning | `page` | `site` | `spider` |
|---|---|---|---|---|
| `MaxDepth` | Link levels below the seed; `0` is the seed alone; none is unlimited | 0 | none | 3 |
| `MaxUrls` | URLs the job may store; none means all, up to `Crawler:MaxUrlsPerJob` | 6 (the URL and 5 redirects) | none (all) | 500 |
| `FollowExternalLinks` | Follow links out to other hosts, not only on the hosts of the job | false | false | true |
| `SeedFromSitemap` | Seed from the sitemaps of the hosts, and wait for them before completing | false | true | false |
| `RedirectScope` | Where a redirect of the seed may lead: `SameHost`, `WwwVariant` (the `www.` or bare form of the host) or `AnyHost` | `AnyHost` | `WwwVariant` | `SameHost` |

`CrawlPresets` (`Core/Domain`) holds the presets: `Crawler:Modes` binds to a dictionary of `CrawlPreset`, and the three above are
built in. `docs/operations.md` shows how to add one. `CrawlJob.Create` copies the settings to the job and nothing else decides a
limit. `Crawler:MaxUrlsPerJob` (default 50,000) becomes the `MaxUrls` of every job that has none, so "all" is bounded.

A request may override only `linkLimit` (`MaxUrls`, 1 to 10,000), `maxDepth` (0 to 10) and `followExternalLinks`, for any mode:
"Whole site with depth 2" is `{ "mode": "site", "maxDepth": 2 }`. The other settings belong to the preset. A preset may be changed
in configuration but not by a request, which keeps what a person can ask for small.

What the settings drive, in the engine:

- **`MaxDepth`, `MaxUrls`, `FollowExternalLinks`** decide which links the parser and the frontier store (`JobScope`,
  `NewUrlInserter`), as before.
- **`SeedFromSitemap`** makes starting the job request a sitemap walk for each of its hosts (`SiteSeeder`,
  `ISitemapStore.RequestRefresh`, an upsert that the next loop run claims; a walk already running is left alone, and sitemaps read
  less than 24 hours ago are not walked again). Nothing is seeded inside the HTTP request. One reconciler, run by the sitemap worker
  on every tick (`SiteSeeder.SeedReady`, `PostgresSiteSeedStore`), seeds every running job with `SeedFromSitemap` and
  `SitemapSeededAt` NULL whose allowed hosts all have a finished request: `CompletedAt` set by the owner of the lease, or abandoned
  (`SitemapBatchHandler.MaxAttempts` claims used and the lease expired). The sitemap URLs of its hosts become depth-0 URLs in chunks
  of 5,000 through `NewUrlInserter`, until the job holds its `MaxUrls` URLs, so URLs that repeat after normalisation do not leave it short. `SitemapUrlCount` (the `urls` of the status) is the number inserted. The seeding holds a lease, not a row lock: each chunk is one short transaction that inserts the URLs and moves the cursor and the count, so pause, cancel and a new allowed host are never blocked, a job paused mid-seed stops at the next chunk, and a seeding that died resumes from its cursor when the lease (5 minutes, renewed with every chunk) expires. A crash or a redeploy between a walk and the seeding only
  delays the seeding to the next tick. A host with no sitemap seeds 0 URLs, and so does an abandoned host, so a job never waits for
  ever. `CompleteSql` does not complete a job with `SeedFromSitemap` that is not seeded.
- **`RedirectScope`** tells `Redirected` which host to allow when a depth-0 seed redirects: any host (`AnyHost`), only the
  `www.` variant of the host (`WwwVariant`), or none (`SameHost`); the frontier adds the host to the job and, for a job with
  `SeedFromSitemap`, requests its sitemaps and reopens seeding. An apex to `www` redirect therefore does not end a whole-site crawl at
  one page. A seed that redirects to a different domain under `WwwVariant` or `SameHost` stops at one page, and the status answers
  `completed` with the `error` sentence "The URL redirects to another domain, which a site crawl does not follow".
- **A depth of 0 shows a page result.** The status of a job with `MaxDepth` 0 carries `result` (the card and the Markdown of the one
  page), says "The crawl was cancelled" when cancelled, is `failed` when it completes with no stored page, and stays `running` while
  that page is parsed or indexed. `limit` is the `MaxUrls` of any other job, so a whole-site crawl reports the server limit.
- **robots.txt is obeyed in every mode** (ADR 0005), and so are politeness and the connect-time address check (ADR 0002): a link to
  `http://10.0.0.1/` ends as `blocked-address`.
- **Existing jobs** keep their behaviour: same host, their own depth and limit, no seeding. Migration 032 backfills the settings from
  the old mode and names them `custom`; `POST /api/v1/crawl-jobs` stays and creates `custom` jobs (without a limit they get
  `Crawler:MaxUrlsPerJob`).

**Token.** `CrawlJobs.Token` is a UUID, unique, set when the job is created. It is not guessable and does not reveal how many
jobs exist. The dashboard keeps its numeric routes, and the status response carries both.

**API** (`CrawlsController`, `CrawlStatusService`; see `docs/api-contract.md`).
- `POST /api/v1/crawls` answers `202` with the token and a `Location` header. `mode` is the name of a preset (unknown is `400`);
  `linkLimit`, `maxDepth` and `followExternalLinks` override it.
- `GET /api/v1/crawls/{token}` always answers `200` (never `202`), with `Retry-After: 2` while the crawl is not done, and `404` for
  an unknown token. A client has one code path.
- Status words: `queued`, `discovering` (only for a job with `SeedFromSitemap`, while its sitemaps are read), `running`,
  `completed`, `failed`, `cancelled`. A crawl with depth 0 that completes with no stored page is `failed`, and `error` holds the
  reason in one sentence.

## Alternatives considered

- One generic form with every setting: it keeps the three intents hidden behind eight fields. The settings exist, but a person picks
  a preset.
- Locking a setting in a preset: not needed yet, since a request can override only three settings.
- Branching on the mode name in the engine: every new mode would need a code change in six places.
- A sitemap-only mode: a site without a sitemap would not be crawled, and a sitemap lists less than the site links to.
- A sequential job id as the public handle: guessable, and it exposes the job count.

## Alternatives and open questions

- The UUID token is a convenience, not a security boundary. `GET /api/v1/crawl-jobs` lists the tokens of every job to any signed-in
  user, and `GET /api/v1/crawls/{token}` checks the sign-in, not the owner. Owner checks need a decision on shared crawls first.
- The status endpoint is polled (`Retry-After: 2`) while the dashboard also listens to SignalR. One of the two could carry the
  status for both; polling stays because API clients have no hub.

## Consequences

- A new mode is configuration: `docs/operations.md` has an example, and `PostgresNewPresetTests` crawls with one built from
  configuration through the frontier, the completion check and the status.
- One server cap, `Crawler:MaxUrlsPerJob`, protects every job that asks for all pages.
- The `page` preset's `MaxUrls = 6` is the redirect limit: a longer chain stops, and the crawl fails.
- A preset with depth 0 is shown as a single page result, whatever its name.
