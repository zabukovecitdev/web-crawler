import { describe, expect, it } from 'vitest'
import type { CrawlMode, CrawlResult, CrawlStatus } from '@/types/api'
import { formatNumber } from '@/lib/format'
import { describeCrawl, nextPoll, parseRetryAfter } from './crawl-status'

const RESULT: CrawlResult = {
  pageId: 9,
  finalUrl: 'https://www.example.com/',
  title: 'Example',
  statusCode: 200,
  indexed: true,
  notIndexedReason: null,
  markdownUrl: '/api/v1/pages/9/markdown',
  contentUrl: '/api/v1/pages/9/content',
}

function crawl(mode: CrawlMode, patch: Partial<CrawlStatus> = {}): CrawlStatus {
  return {
    token: 't',
    jobId: 1,
    mode,
    url: 'https://example.com/',
    status: 'running',
    done: false,
    createdAt: '2026-12-01T10:00:00Z',
    startedAt: null,
    completedAt: null,
    counts: { discovered: 0, fetched: 0, stored: 0, indexed: 0, failed: 0, skipped: 0 },
    limit: null,
    sitemap: null,
    result: null,
    error: null,
    ...patch,
  }
}

describe('describeCrawl for a single page', () => {
  it('waits while the crawl is not done', () => {
    expect(describeCrawl(crawl('page', { status: 'queued' }))).toEqual({ kind: 'page-pending' })
  })

  it('shows the result once it is there', () => {
    const view = describeCrawl(crawl('page', { status: 'completed', done: true, result: RESULT }))
    expect(view).toEqual({ kind: 'page-result', result: RESULT })
  })

  it('shows the error sentence when the crawl failed', () => {
    const view = describeCrawl(crawl('page', { status: 'failed', done: true, error: 'robots.txt disallows this page' }))
    expect(view).toEqual({ kind: 'page-failed', error: 'robots.txt disallows this page' })
  })

  it('has a fallback sentence when the failure has no error', () => {
    const view = describeCrawl(crawl('page', { status: 'cancelled', done: true }))
    expect(view).toEqual({ kind: 'page-failed', error: 'The crawl did not finish.' })
  })
})

describe('describeCrawl for a whole site', () => {
  it('says the sitemaps are being read while discovering', () => {
    expect(describeCrawl(crawl('site', { status: 'discovering' }))).toEqual({ kind: 'site', line: 'Reading sitemaps…' })
  })

  it('counts the sitemap URLs', () => {
    const view = describeCrawl(crawl('site', { sitemap: { found: true, urls: 1240 } }))
    expect(view).toEqual({ kind: 'site', line: `Sitemap: ${formatNumber(1240)} URLs` })
  })

  it('says when there is no sitemap', () => {
    const view = describeCrawl(crawl('site', { sitemap: { found: false, urls: 0 } }))
    expect(view).toEqual({ kind: 'site', line: 'No sitemap; following links' })
  })

  it('shows nothing before the sitemaps are read', () => {
    expect(describeCrawl(crawl('site'))).toEqual({ kind: 'site', line: '' })
  })
})

describe('describeCrawl for a spider', () => {
  it('shows the links found against the limit', () => {
    const view = describeCrawl(crawl('spider', { limit: 500, counts: { ...crawl('spider').counts, discovered: 312 } }))
    expect(view).toEqual({ kind: 'spider', line: '312 of 500 links', percent: 62.4 })
  })

  it('never shows more than the limit', () => {
    const view = describeCrawl(crawl('spider', { limit: 500, counts: { ...crawl('spider').counts, discovered: 530 } }))
    expect(view).toEqual({ kind: 'spider', line: '500 of 500 links', percent: 100 })
  })

  it('shows only the count when there is no limit', () => {
    const view = describeCrawl(crawl('spider', { counts: { ...crawl('spider').counts, discovered: 7 } }))
    expect(view).toEqual({ kind: 'spider', line: '7 links', percent: null })
  })
})

describe('polling', () => {
  it('reads Retry-After in seconds and defaults to two seconds', () => {
    expect(parseRetryAfter('5')).toBe(5000)
    expect(parseRetryAfter(null)).toBe(2000)
    expect(parseRetryAfter('soon')).toBe(2000)
    expect(parseRetryAfter('0')).toBe(2000)
  })

  it('keeps polling at the Retry-After interval while the crawl is not done', () => {
    expect(nextPoll({ status: crawl('page'), retryAfterMs: 3000 })).toBe(3000)
  })

  it('stops polling when the crawl is done', () => {
    expect(nextPoll({ status: crawl('page', { status: 'completed', done: true }), retryAfterMs: 2000 })).toBe(false)
  })

  it('does not poll before the first answer', () => {
    expect(nextPoll(undefined)).toBe(false)
  })
})
