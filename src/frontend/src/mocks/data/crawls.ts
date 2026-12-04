import type { CrawlJobDto, CrawlResult, CrawlStatus, CrawlStatusWord } from '@/types/api'

const PROGRESS_MS = 6000
const SITE_URLS = 1240
const SITE_LIMIT = 50_000
const started = new Map<string, number>()

export function trackCrawl(token: string): void {
  started.set(token, Date.now())
}

function ratioOf(job: CrawlJobDto): number {
  const since = started.get(job.token)
  if (since === undefined) {
    return job.status === 'Running' ? 0.6 : 1
  }
  return Math.min((Date.now() - since) / PROGRESS_MS, 1)
}

const showsPage = (job: CrawlJobDto): boolean => job.settings.result === 'page'

function failureOf(job: CrawlJobDto): string | null {
  if (showsPage(job) && job.host.startsWith('blocked')) {
    return 'robots.txt disallows this page'
  }
  return null
}

function wordOf(job: CrawlJobDto, ratio: number): CrawlStatusWord {
  if (job.status === 'Cancelled') {
    return 'cancelled'
  }
  if (ratio >= 1) {
    return failureOf(job) ? 'failed' : 'completed'
  }
  if (ratio < 0.2) {
    return 'queued'
  }
  return job.settings.seedFromSitemap && ratio < 0.5 ? 'discovering' : 'running'
}

function resultOf(job: CrawlJobDto): CrawlResult {
  return {
    pageId: 3,
    finalUrl: job.seedUrls[0],
    title: 'Crawl delay',
    statusCode: 200,
    indexed: true,
    notIndexedReason: null,
    markdownUrl: '/api/v1/pages/3/markdown',
    contentUrl: '/api/v1/pages/3/content',
  }
}

function discoveredOf(job: CrawlJobDto, ratio: number): number {
  const total = showsPage(job) ? 1 : job.settings.seedFromSitemap ? SITE_URLS : (job.maxUrls ?? 500)
  return Math.round(total * ratio)
}

function modeParts(job: CrawlJobDto, ratio: number, status: CrawlStatusWord): Pick<CrawlStatus, 'limit' | 'sitemap' | 'result'> {
  const site = job.settings.seedFromSitemap && ratio >= 0.5
  return {
    limit: showsPage(job) ? null : (job.maxUrls ?? SITE_LIMIT),
    sitemap: site ? { found: !job.host.startsWith('nositemap'), urls: SITE_URLS } : null,
    result: showsPage(job) && status === 'completed' ? resultOf(job) : null,
  }
}

export function crawlStatusOf(job: CrawlJobDto): CrawlStatus {
  const ratio = ratioOf(job)
  const status = wordOf(job, ratio)
  const done = status === 'completed' || status === 'failed' || status === 'cancelled'
  const discovered = discoveredOf(job, ratio)
  return {
    token: job.token,
    jobId: job.id,
    mode: job.mode,
    url: job.seedUrls[0],
    status,
    done,
    createdAt: job.createdAt,
    startedAt: job.startedAt,
    completedAt: done ? new Date().toISOString() : null,
    counts: { discovered, fetched: discovered, stored: discovered, indexed: discovered, failed: 0, skipped: 0 },
    settings: job.settings,
    ...modeParts(job, ratio, status),
    error: failureOf(job),
  }
}
