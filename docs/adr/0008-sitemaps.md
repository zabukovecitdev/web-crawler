# 0008. Sitemaps

Status: Accepted, amended by [ADR 0019](0019-clean-content-for-agents.md): sitemaps are read once, when a site crawl starts; there is no sitemap refresh and no sitemap tables.

## Decision

**Queue (`PostgresSitemapStore`, `SitemapBatchHandler`, `SitemapEnqueueSchedule`).**
- One row in `SitemapRequests` per host is the queue. A claim sets a lease with `FOR UPDATE SKIP LOCKED`, like the other work
  queues. A refresh replaces the files of a host in one transaction.
- The loop runs every second but queues finished hosts at most once per `SitemapEnqueueSchedule.Interval`. It queues the hosts
  of completed jobs. It does not seed jobs (see below), so a long walk never delays seeding.
- A claim prefers a host that a running job with `SeedFromSitemap` still waits for, then the oldest request, so the host of a new
  crawl does not queue behind the weekly batch.
- When the walk is cancelled because the worker is shut down, `Release` gives the lease and the attempt back, so a redeploy does not
  leave the host locked for the 2 hours of the lease.
- A host that failed keeps its queue row, so another run picks it up when the lease ends: the lease is the backoff. After
  `MaxAttempts` claims without a finished walk, the host waits for the next weekly refresh.
- A refresh requested while a walk runs stays queued (`CompletedAt` NULL), so the request is not lost.
- `SitemapClaim.LeaseUntil` is the ownership token. `Complete` writes only while the queue row still holds exactly that value,
  and returns false otherwise.
- **The lease is 2 hours.** A walk fetches at most 50 files. Each fetch waits at most 60 s for the host delay
  (`SitemapLimits.MaxFetchWait`) and then downloads under `Crawler:SitemapTimeoutSeconds` (30 s by default, 60 s when the
  lease was chosen). That is at most 50 x (60 s + 60 s) = 100 minutes, plus the robots.txt fetch. Two hours leave room, so a
  running walk keeps its lease.
- **Fetch slots.** `ReserveFetchSlot` is one statement. The row lock of the UPDATE serializes callers, and RETURNING sees the new
  value, so the booked slot is the new `NextAllowedAt` minus the delay. A missing host row returns no row, which means no wait.

**Walk (`SitemapDiscovery`, `SitemapRefresher`).**
- The sitemap URLs come from the `Sitemap:` lines of robots.txt, else `/sitemap.xml`.
- The walk takes the seeds first, then the children of the indexes: at most 2 levels and 50 downloads. Failed or unparsable
  children count against the limit.
- Each fetch waits for the host delay and respects robots.txt.
- A walk that found a file, or found only 404 and 410 answers, replaces the stored data. `Gone` means that the walk downloaded
  at least one URL and every download answered 404 or 410. A walk with no files and only transient failures keeps the old data.

**Download and parse (`HttpSitemapSource`, `SitemapParser`, `SitemapLimits`).**
- The sitemap client follows no redirects and does not decompress. The parser sees the raw bytes and caps the decompressed size
  itself. A body over 10 MB, a network error and a timeout give status 0. `ISitemapSource` never throws for HTTP or network errors.
- A gzip body is streamed into the XML reader, capped at 50 MB. A larger stream (a gzip bomb) gives null.
- DTDs are prohibited and no resolver is set, so the parser is safe against XXE. Only http and https URLs of the same host stay. A
  file keeps at most 50,000 entries.

**Overview (`PostgresSitemapReader`, `SitemapOverviewService`).** A sitemap URL counts as crawled when a page of the host with
the same normalized URL has a fetch. When several jobs hold that page, the newest crawl wins. A URL that is not crawled shows as
Blocked when robots.txt disallows it for our user agent. `SitemapEntry.NormalizedLoc` is the key to the crawled pages.

**Seeding a crawl job (`SiteSeeder`, `SiteSeedBatchHandler`, `PostgresSiteSeedStore`, ADR 0018).**
- **The reconciler is the only trigger.** `SiteSeedBatchHandler` is a loop of its own. Every second `SiteSeeder.Reconcile` first
  requests a walk (`RequestWaitingHosts`) for every allowed host of a running job with `SeedFromSitemap` that the job has not seeded
  yet, when the host has no request or its last completed walk is older than 24 hours (`SiteSeeder.FreshFor`). A request that is
  running or abandoned is left alone, so a host that cannot be read is not retried every second. Then it seeds every such job whose
  hosts are all finished: completed, or abandoned (attempts used up and lease expired). The API does not know about sitemaps: a
  job that is started there is picked up by the next tick, also after a rolling deploy. A redirect to a new host (`AllowHostSql`)
  makes the same request, with the same rule.
- **Progress is one row per job and host**, `JobSeedHosts(JobId, Host, Cursor, Inserted, SeededAt)`. The rows of a host are read
  with `Host = @Host AND Id > @Cursor ORDER BY Id LIMIT 5000` (index `IX_SitemapUrls_Host_Id`, migration 032), one host at a time. A
  chunk is one short transaction: lock the job row, insert the URLs, then move the cursor with `WHERE Cursor = @Held AND SeededAt IS
  NULL` for a job that is still running. If another worker moved the cursor first, or the job was paused or cancelled, no row
  changes and the chunk rolls back. That is the only fence: there is no lease, a second worker stops after one chunk, and a resumed
  job continues at its cursor at once. A host is done when a chunk has fewer rows than the chunk size or the job holds its
  `MaxUrls`.
- **A job is seeded when every allowed host has a seeded row.** `SitemapSeededAt` and `SitemapUrlCount` (the `urls` of the
  status) are derived from the rows (`SeedSql`), and the completion gate of `CompleteSql` asks the same. A redirect that adds a host
  only appends it to `AllowedHosts` and requests its walk: the job is unseeded again, the hosts that were seeded stay as they are,
  and only the new host is seeded when its walk is done. The `SitemapSeeded` event is published when the last
  host is seeded: `SeedReady` returns the jobs it finished and `Reconcile` publishes one event for each. A job is finished once, because chunks
  of a job are serialized by the job row lock and the cursor fence.
- **One lock order.** `NewUrlInserter` takes the job row (`FOR NO KEY UPDATE`) in its own statement before every insert, so seeding,
  parsing, redirects and the seeds lock the job row first and `DiscoveredUrls` second, and the number of free slots under `MaxUrls`
  is counted after the lock. Parsing of one job commits one after the other at that point.
- **Another source of URLs** (a feed, an index) would add its own request step to `Reconcile` and its own per-host progress rows,
  and the completion gate would ask for every source. Nothing else changes: `NewUrlInserter` applies the scope and the cap.
