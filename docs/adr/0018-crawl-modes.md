# 0018. Crawl modes

Status: Accepted

## Context

A crawl job has many settings (seed URLs, allowed hosts, maximum depth, maximum URLs). A person who wants one page as Markdown, or
a whole site indexed, must know them all. Three intents cover what people ask for, so a crawl starts with one choice: a mode.

## Decision

**Every crawl is defined by the same generic settings, and a mode is a named, partly locked preset of them.** The engine (the
frontier, the parser, the seeder, the completion check and the status) reads the settings of the job and never its mode name. The
mode is stored on the job (`CrawlJobs.Mode`) only to show it and to return it from the API. A new mode is a new entry in
configuration, with no code change. A new setting is code: about 6 files plus docs and tests, and about 15 when a request
may replace it (see "How to add a setting").

### The settings

`CrawlSettings` (`Core/Domain`) is a record with init properties and defaults. A job holds one (`CrawlJob.Settings`), and so do
`ClaimedUrl` and `FetchToParse`, which the frontier and the parser read from the job row. A job stores it as one `Settings jsonb`
column, the only source of truth. A key that is missing reads as the default of the property, so a new setting needs no migration.

| Setting | Meaning | Default | `page` | `site` | `spider` |
|---|---|---|---|---|---|
| `MaxDepth` | Link levels below the seed; `0` is the seed alone; none is unlimited | none | 0 | none | 3 |
| `MaxUrls` | URLs the job may store; none means all, up to the ceiling `MaxUrlsPerJob` | none | none | none | 500 |
| `MaxRedirects` | Redirects the crawl follows one after the other; the next one is rejected | 5 | 5 | 5 | 5 |
| `FollowExternalLinks` | Follow links out to other hosts, not only on the hosts of the job | false | false | false | true |
| `SeedFromSitemap` | Seed from the sitemaps of the hosts, and wait for them before completing | false | false | true | false |
| `RedirectScope` | Where a redirect of a seed may lead: `SameHost`, `WwwVariant` (the `www.` or bare form of the host) or `AnyHost` | `SameHost` | `AnyHost` | `WwwVariant` | `SameHost` |
| `Result` | What the status shows: `Page` (the one page, as a result card) or `Progress` (counts) | `Progress` | `Page` | `Progress` | `Progress` |

A job without a preset, one made by `POST /api/v1/crawl-jobs` or before modes, has the defaults (it stays on its hosts, does not
seed from a sitemap and shows its progress), its own `MaxDepth` and `MaxUrls`, and the mode `custom`.

### Presets, locks and limits

A preset (`CrawlPreset`) is `Defaults` (a `CrawlSettings`), `Overridable` (the names of the settings a request may replace),
`Title` and `Line` (the text the dashboard shows). `CrawlPresetOptions` (`Core/Domain`) holds them, bound from `Crawler:Modes`; the
three above are built in. `CrawlLimits` holds the numbers of the server, bound from `Crawler`:

| Limit | Default | Meaning |
|---|---|---|
| `MaxUrlsPerJob` | 50,000 | The ceiling of `MaxUrls`: the effective limit of a job is `Min(settings.MaxUrls ?? ceiling, ceiling)`, for built-in and configured presets and for the legacy request |
| `MaxLinkLimit` | 10,000 | The largest `linkLimit` of a request |
| `MaxDepth` | 10 | The largest `maxDepth` of a request |

| Preset | Overridable by a request |
|---|---|
| `page` | nothing: the preset is locked |
| `site` | `maxDepth`, `linkLimit` |
| `spider` | `maxDepth`, `linkLimit`, `followExternalLinks` |

The names of `Overridable` are the fields of the request (`linkLimit` replaces `MaxUrls`). `CrawlRequestMapper` applies the
overrides in one generic place: an override of a locked setting, a value out of its range (from `CrawlLimits`), an unknown mode and
an invalid URL are all collected and answered together as one `400` with a field error each. The preset does the rest.

`CrawlPresetValidator` (`ValidateOnStart` in the API and the worker) fails the start with a message that names the entry when a
preset has a name that is not a lower-case slug of 1 to 64 characters or is `custom`, a number out of range, an undefined enum
value or an `Overridable` name that is not a setting. A preset of the configuration is merged into the built-in preset of the same
name, field by field; the names of `Overridable` are added to the built-in ones.

### What the settings drive

- **`MaxDepth`, `MaxUrls`, `FollowExternalLinks`** decide which links the parser and the frontier store (`JobScope`,
  `NewUrlInserter`). The SQL reads the three it needs with jsonb operators (`JobSettingsSql`); the queries filter by job and
  status, so no index on the settings is needed and nothing is stored twice.
- **`SeedFromSitemap`** makes the job wait for the sitemaps of its hosts and add their URLs to the crawl. The reconciler of the
  seeding loop (`SiteSeeder.Reconcile`) is the only trigger: it requests a walk for each host that the job still waits for and seeds
  the job once all its hosts are finished, in chunks of 5,000 per host, until the job holds its `MaxUrls` URLs. Starting a job in the
  API does nothing for it; the next tick picks the job up. A host with no sitemap seeds 0 URLs, so a job never waits for ever.
  `CompleteSql` does not complete a job with `SeedFromSitemap` while one of its allowed hosts is not seeded. The status shows
  `discovering` until then, and `sitemap.urls` is the number of URLs that were inserted. The design (progress per host, no lease, the
  job row lock) is in [ADR 0008](0008-sitemaps.md).
- **`RedirectScope` and `IsSeed`.** `RedirectScope.Allows(host, target)` says where a redirect may lead. `Redirected` allows the
  target host of a redirect (the frontier adds it to the job and, with `SeedFromSitemap`, requests its sitemaps) only when the
  redirecting URL is a seed: `DiscoveredUrls.IsSeed` is set by `AddSeeds` for the seed URLs of the job, and the target of a redirect
  of a seed keeps the mark, so `http://a` to `https://a` to `https://www.a` still reaches the `www` host. A sitemap URL is
  inserted at depth 0 but is not a seed, so a sitemap URL that redirects to a foreign host never adds that host, whatever the scope.
  Without the mark, a depth of 0 stood for a seed, which sitemap URLs share.
- **`MaxRedirects`.** `DiscoveredUrls.RedirectHops` counts the redirects that led to a URL (0 for a link or a seed). `Redirected`
  stores the target with `RedirectHops + 1`, and rejects it when `RedirectHops` has reached `MaxRedirects`: the link ends as
  `redirect-rejected`, which has its own sentence in the status ("The redirect was not followed: it passes the redirect limit of
  this crawl, or its target is not an http or https address"). Counting through `Depth` was the alternative: it would make a redirect
  use a link level, so an apex to `www` redirect would cost a level of `MaxDepth`. A counter column costs one column with a
  constant default (no rewrite, ADR 0010) and leaves the meaning of `Depth` alone. The redirect budget used to hide in
  `MaxUrls = 6`, which a `linkLimit` override changed; it is a setting of its own now.
- **`Result`.** The status of a job with `Result = Page` carries `result` (the card and the Markdown of the one page), says "The
  crawl was cancelled" when cancelled, is `failed` when it completes with no stored page, and stays `running` while that page is
  parsed or indexed. `limit` is the `MaxUrls` of any other job. `FinalLink` reads at most `MaxRedirects + 1` links and requires
  `Result = Page` to name a final link from several, so a whole site with a depth of 0, or a job with several seeds, never shows
  an arbitrary page as "the result". `Result = Page` is meant for a preset with a depth of 0.
- **robots.txt is obeyed in every mode** (ADR 0005), and so are politeness and the connect-time address check (ADR 0002): a link to
  `http://10.0.0.1/` ends as `blocked-address`.

### Token and API

`CrawlJobs.Token` is a UUID, unique, set when the job is created. It is not guessable and does not reveal how many jobs exist.
The dashboard keeps its numeric routes, and the status response carries both.

- `GET /api/v1/crawl-modes` lists the limits and every mode with its title, line, settings and `overridable` names. The dashboard
  renders the picker and the settings step from it and branches on no mode name; it keeps an icon by name with a generic fallback.
- `POST /api/v1/crawls` answers `202` with the token and a `Location` header made from the route of `GET /crawls/{token}`. `mode`
  is the name of a preset. `400` carries the problems of the request; a failure to start the job is `404` or `409`, and a job that
  was inserted and failed to start is cancelled, so no `Pending` job is left behind.
- `GET /api/v1/crawls/{token}` always answers `200` (never `202`), with `Retry-After: 2` while the crawl is not done (exposed to
  browsers by CORS), and `404` for an unknown token. `settings` carries every setting, camelCase, enums in lower case.
- Status words: `queued`, `discovering` (only for a job with `SeedFromSitemap`, while its sitemaps are read), `running`,
  `completed`, `failed`, `cancelled`.

## How to add a setting

1. `src/SamoBot.Core/Domain/CrawlSettings.cs`: one property with its default.
2. `src/SamoBot.Core/Domain/CrawlPresetOptions.cs`: one line in each built-in preset whose value differs from the default.
3. The code that enforces it: `JobScope` or `CrawlOutcome` for a rule per link, `CrawlStatusService` for the status, a constant in
   `src/SamoBot.Adapters/Postgres/JobSettingsSql.cs` when a query needs the value. The `COALESCE` default in that constant must
   equal the C# default, because an older row has no key for the setting and SQL reads it as that `COALESCE` value.
4. If a request may replace it: its name in `OverridableSettings`, its field in `CreateCrawlRequest`, one line in
   `CrawlRequestMapper.Overrides`, and its range in `CrawlPresetValidator`. In the dashboard: its name in `CrawlOverridable` and
   its field in `CreateCrawlRequest` (`src/frontend/src/types/api.ts`), the form in `src/frontend/src/features/crawl/crawl-modes.ts`
   (`CrawlForm`, `initialForm`, `validateForm`, `buildCrawlRequest`), and its input in `ModeFields.tsx` and `ModeSettingsForm.tsx`.
5. The DTO: `CrawlSettingsDto` in `src/SamoBot.Api/Contracts/CrawlModeContracts.cs`, the type `CrawlSettings` in
   `src/frontend/src/types/api.ts`, and the mock in `src/frontend/src/mocks/data/crawlModes.ts`.
6. Docs: the table above, `docs/api-contract.md` and `docs/operations.md`.
7. Tests: `CrawlPresetOptionsTests`, `CrawlPresetsConfigurationTests` (the binding pins every setting), the field list of
   `ApiJsonContractTests`, and a test of the enforcement.

There is no migration: the column is jsonb and a missing key reads as the default (in SQL, the `COALESCE` default of step 3).

## How to add a mode

Add an entry to `Crawler:Modes` (`docs/operations.md` has an example). It needs a title and a line for the picker, its settings
under `Defaults` and the names of the settings a request may replace under `Overridable`. The dashboard lists it with a generic icon.

## Migration

Migration `031_AddCrawlModes` holds all the schema of this feature: `CrawlJobs.Mode` (64 characters, default `custom`),
`Settings jsonb` (existing rows get the defaults with their old `MaxDepth` and `MaxUrls`, and the two old columns are dropped),
`Token` (unique), the table `JobSeedHosts` (the sitemap seeding progress, one row per job and host; `SitemapSeededAt` and
`SitemapUrlCount` of a job are derived from it) and `DiscoveredUrls.IsSeed` and `RedirectHops`. Migration `032` adds the
`SitemapUrls (Host, Id)` index that the seeding reads use, with `CREATE INDEX CONCURRENTLY` (ADR 0010). 031 sets a `lock_timeout`,
and its `Down` throws, because clients hold the tokens (ADR 0010).

Earlier builds of this branch had 031 to 033, which were never released (they are not on `main`), so they were merged into 031 and
the index became 032. **A database that already ran one of those builds needs a manual reset** (recreate it, for example
`docker compose down -v`), because the migration table records them as applied. Stop the workers before migrating, because a worker
of the old version reads the columns that 031 drops (`docs/operations.md`).

## Reviewing this feature

| Concern | Where |
|---|---|
| The settings and their defaults | `src/SamoBot.Core/Domain/CrawlSettings.cs`, `RedirectScope.cs` |
| Presets, locks and limits | `CrawlPreset.cs`, `CrawlPresetOptions.cs`, `CrawlLimits.cs`, `OverridableSettings.cs` in `Core/Domain`; the start checks in `src/SamoBot.Adapters/Crawling/CrawlPresetValidator.cs` |
| The request and its overrides | `src/SamoBot.Api/Contracts/CrawlRequestMapper.cs`, `CrawlsController.cs` |
| `GET /crawl-modes` and the settings DTO | `CrawlModesController.cs`, `Contracts/CrawlModeContracts.cs` |
| The status | `src/SamoBot.Core/Jobs/CrawlStatusService.cs`, `JobLinkReaderExtensions.cs` (`FinalLink`), `LinkReasons.cs`, `Api/Controllers/CrawlStatusController.cs` |
| What the settings do to links | `Core/Parsing/JobScope.cs`, `Core/Domain/CrawlOutcome.cs` (redirects), `Adapters/Postgres/NewUrlInserter.cs`, `JobSettingsSql.cs` |
| Frontier, redirects and completion | `Adapters/Postgres/PostgresUrlFrontier.cs`, `PostgresCrawlJobRepository.cs` (`CompleteSql`) |
| Sitemap seeding | `Core/Sitemaps/SiteSeeder.cs`, `SiteSeedBatchHandler.cs`; `Adapters/Postgres/PostgresSiteSeedStore.cs`, `SeedSql.cs`, `JobLock.cs`; ADR 0008 |
| Schema | `src/SamoBot.Migrations/Migrations/031_AddCrawlModes.cs`, `032_AddSitemapUrlsHostIdIndex.cs` |
| The dashboard flow | `src/frontend/src/features/crawl/`: `NewCrawlDialog.tsx`, `ModePicker.tsx`, `ModeSettingsForm.tsx`, `crawl-modes.ts` (form rules), `crawl-problems.ts` (server field errors) |
| The status view | `CrawlModeSection.tsx`, `PageResultCard.tsx`, `crawl-status.ts`, `useCrawlStatus.ts` (polling) |
| Mocks for the dashboard | `src/frontend/src/mocks/data/crawlModes.ts`, `crawls.ts`, `mocks/handlers/crawls.ts` |
| Tests | `src/SamoBot.Tests`: `Api/Crawl*Tests.cs`, `Domain/CrawlPresetOptionsTests.cs`, `Composition/CrawlPreset*Tests.cs`, `Jobs/CrawlStatusServiceTests.cs`, `Postgres/PostgresSiteSeed*Tests.cs`, `PostgresNewPresetTests.cs`; the frontend `*.test.ts(x)` beside their files; `scripts/smoke-test.sh` |

## Alternatives considered

- One generic form with every setting: it keeps the three intents hidden behind eight fields. The settings exist, but a person
  picks a preset.
- Flat columns for each setting, and generated columns for the ones the SQL reads: every new setting would touch the table, the
  repository and its queries. One jsonb value does not, and the queries read it with an operator.
- Branching on the mode name in the engine, or on proxies such as a depth of 0: every new mode would need a code change in six
  places, and a whole site with a depth of 0 would show a page as its result.
- A sitemap-only mode: a site without a sitemap would not be crawled, and a sitemap lists less than the site links to.
- A sequential job id as the public handle: guessable, and it exposes the job count.

## Open questions

- The UUID token is a convenience, not a security boundary. `GET /api/v1/crawl-jobs` lists the tokens of every job to any
  signed-in user, and `GET /api/v1/crawls/{token}` checks the sign-in, not the owner. Owner checks need a decision on shared
  crawls first.
- A sitemap walk that found no file and had only transient failures (timeouts, 5xx) is still a completed walk: it keeps the old
  data and counts as fresh for 24 hours (`SiteSeeder.FreshFor`), so a crawl in that window seeds from the old data, or from none.
- Seeding serialises the commits of one job: a chunk and every parse commit of the same job take the job row lock, so a large
  seeding of 5,000 URLs per chunk briefly delays the parsing of that job.
- A job of the mode `custom` (made by `POST /api/v1/crawl-jobs` or before modes) has no preset: it has the default settings, so it
  stays on its hosts and never seeds from a sitemap.
- The status endpoint is polled (`Retry-After: 2`) while the dashboard also listens to SignalR. One of the two could carry the
  status for both; polling stays because API clients have no hub.
- A paused job is reported as `running` with `done` false, so a client polls a job that waits for a person.
- `Overridable` names of a configured preset are added to those of the built-in preset of the same name, so configuration cannot
  lock a setting of a built-in mode. A preset of another name can.
- The status does not expose the target of a rejected redirect. The off-site redirect sentence is chosen by the scope of the job,
  not by the host the redirect went to; naming the host would need it stored on the link.

## Consequences

- A new mode is configuration: `docs/operations.md` has an example, and `PostgresNewPresetTests` crawls with one built from
  configuration through the frontier, the completion check and the status.
- One server ceiling, `Crawler:MaxUrlsPerJob`, protects every job.
- The redirect budget, the page result and the seed mark are settings and columns, not side effects of other numbers.
- The `Settings` of a job never changes after it is created, so changing a preset affects new crawls only.
