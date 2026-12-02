import type { CrawlResult, CrawlStatus } from '@/types/api'
import { formatNumber } from '@/lib/format'

export type StatusReply = { status: CrawlStatus; retryAfterMs: number }

export type CrawlView =
  | { kind: 'page-pending' }
  | { kind: 'page-result'; result: CrawlResult }
  | { kind: 'page-failed'; error: string }
  | { kind: 'site'; line: string }
  | { kind: 'spider'; line: string; percent: number | null }

const DEFAULT_RETRY_MS = 2000
const DEFAULT_ERROR = 'The crawl did not finish.'

export function parseRetryAfter(header: string | null): number {
  const seconds = Number(header)
  return header !== null && Number.isFinite(seconds) && seconds > 0 ? seconds * 1000 : DEFAULT_RETRY_MS
}

export function nextPoll(reply: StatusReply | undefined): number | false {
  return reply === undefined || reply.status.done ? false : reply.retryAfterMs
}

function pageView(crawl: CrawlStatus): CrawlView {
  if (crawl.result) {
    return { kind: 'page-result', result: crawl.result }
  }
  return crawl.done ? { kind: 'page-failed', error: crawl.error ?? DEFAULT_ERROR } : { kind: 'page-pending' }
}

function sitemapLine(crawl: CrawlStatus): string {
  if (crawl.status === 'discovering') {
    return 'Reading sitemaps…'
  }
  if (!crawl.sitemap) {
    return ''
  }
  return crawl.sitemap.found ? `Sitemap: ${formatNumber(crawl.sitemap.urls)} URLs` : 'No sitemap; following links'
}

function siteView(crawl: CrawlStatus): CrawlView {
  const limit = crawl.limit === null ? '' : `Stops at ${formatNumber(crawl.limit)} pages`
  return { kind: 'site', line: [sitemapLine(crawl), limit].filter(Boolean).join(' · ') }
}

function spiderView(crawl: CrawlStatus): CrawlView {
  const found = Math.min(crawl.counts.discovered, crawl.limit ?? Infinity)
  if (crawl.limit === null) {
    return { kind: 'spider', line: `${formatNumber(found)} links`, percent: null }
  }
  return { kind: 'spider', line: `${formatNumber(found)} of ${formatNumber(crawl.limit)} links`, percent: (found / crawl.limit) * 100 }
}

const VIEWS = new Map<string, (crawl: CrawlStatus) => CrawlView>([
  ['page', pageView],
  ['site', siteView],
  ['spider', spiderView],
])

export function describeCrawl(crawl: CrawlStatus): CrawlView {
  return (VIEWS.get(crawl.mode) ?? spiderView)(crawl)
}
