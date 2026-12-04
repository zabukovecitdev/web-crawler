import { describe, expect, it } from 'vitest'
import { jobSettings } from '@/mocks/data/crawlModes'
import { formatNumber } from '@/lib/format'
import { RESULT, statusOf } from './statusFixture'
import { describeCrawl, nextPoll, parseRetryAfter } from './crawl-status'

describe('describeCrawl for a single page', () => {
  it('waits while the crawl is not done', () => {
    expect(describeCrawl(statusOf('page', { status: 'queued' }))).toEqual({ kind: 'page-pending' })
  })

  it('shows the result once it is there', () => {
    const view = describeCrawl(statusOf('page', { status: 'completed', done: true, result: RESULT }))
    expect(view).toEqual({ kind: 'page-result', result: RESULT })
  })

  it('shows the error sentence when the crawl failed', () => {
    const view = describeCrawl(statusOf('page', { status: 'failed', done: true, error: 'robots.txt disallows this page' }))
    expect(view).toEqual({ kind: 'page-failed', error: 'robots.txt disallows this page' })
  })

  it('has a fallback sentence when the failure has no error', () => {
    const view = describeCrawl(statusOf('page', { status: 'cancelled', done: true }))
    expect(view).toEqual({ kind: 'page-failed', error: 'The crawl did not finish.' })
  })
})

describe('describeCrawl for a whole site', () => {
  it('says the sitemaps are being read while discovering', () => {
    expect(describeCrawl(statusOf('site', { status: 'discovering' }))).toEqual({ kind: 'site', line: 'Reading sitemaps…' })
  })

  it('counts the sitemap URLs', () => {
    const view = describeCrawl(statusOf('site', { sitemap: { found: true, urls: 1240 } }))
    expect(view).toEqual({ kind: 'site', line: `Sitemap: ${formatNumber(1240)} URLs` })
  })

  it('says when there is no sitemap', () => {
    const view = describeCrawl(statusOf('site', { sitemap: { found: false, urls: 0 } }))
    expect(view).toEqual({ kind: 'site', line: 'No sitemap; following links' })
  })

  it('shows the sitemap line of a site crawl that has not been seeded yet', () => {
    expect(describeCrawl(statusOf('site', { status: 'discovering' }))).toEqual({ kind: 'site', line: 'Reading sitemaps…' })
  })

  it('shows the page limit the server reports', () => {
    const view = describeCrawl(statusOf('site', { limit: 50_000, sitemap: { found: true, urls: 1240 } }))
    expect(view).toEqual({ kind: 'site', line: `Sitemap: ${formatNumber(1240)} URLs · Stops at ${formatNumber(50_000)} pages` })
  })

  it('shows the page limit while the sitemaps are read', () => {
    expect(describeCrawl(statusOf('site', { status: 'discovering', limit: 777 }))).toEqual({ kind: 'site', line: 'Reading sitemaps… · Stops at 777 pages' })
  })
})

describe('describeCrawl for a crawl that shows its progress', () => {
  it('shows the links found against the limit', () => {
    const view = describeCrawl(statusOf('spider', { limit: 500, counts: { ...statusOf('spider').counts, discovered: 312 } }))
    expect(view).toEqual({ kind: 'progress', line: '312 of 500 links', percent: 62.4 })
  })

  it('never shows more than the limit', () => {
    const view = describeCrawl(statusOf('spider', { limit: 500, counts: { ...statusOf('spider').counts, discovered: 530 } }))
    expect(view).toEqual({ kind: 'progress', line: '500 of 500 links', percent: 100 })
  })

  it('says one link in the singular', () => {
    const view = describeCrawl(statusOf('spider', { counts: { ...statusOf('spider').counts, discovered: 1 } }))
    expect(view).toEqual({ kind: 'progress', line: '1 link', percent: null })
  })

  it('shows only the count when there is no limit', () => {
    const view = describeCrawl(statusOf('spider', { counts: { ...statusOf('spider').counts, discovered: 7 } }))
    expect(view).toEqual({ kind: 'progress', line: '7 links', percent: null })
  })
})

describe('describeCrawl picks the view from the data and not from the name of the mode', () => {
  it.each(['custom', 'docs'])('shows the progress of %s', (mode) => {
    const view = describeCrawl(statusOf(mode, { limit: 100, counts: { ...statusOf(mode).counts, discovered: 25 } }))
    expect(view).toEqual({ kind: 'progress', line: '25 of 100 links', percent: 25 })
  })
})

describe('describeCrawl by the data of the status', () => {
  const asPage = { ...jobSettings('page', null, null) }

  it('shows the page view for any mode whose settings show a page', () => {
    expect(describeCrawl(statusOf('docs', { settings: asPage }))).toEqual({ kind: 'page-pending' })
  })

  it('shows the result card as soon as there is a result', () => {
    const view = describeCrawl(statusOf('docs', { status: 'completed', done: true, result: RESULT }))
    expect(view).toEqual({ kind: 'page-result', result: RESULT })
  })

  it('shows the sitemap line when the status has a sitemap, whatever the mode is called', () => {
    expect(describeCrawl(statusOf('docs', { sitemap: { found: true, urls: 5 } }))).toEqual({ kind: 'site', line: `Sitemap: ${formatNumber(5)} URLs` })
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
    expect(nextPoll({ status: statusOf('page'), retryAfterMs: 3000 })).toBe(3000)
  })

  it('stops polling when the crawl is done', () => {
    expect(nextPoll({ status: statusOf('page', { status: 'completed', done: true }), retryAfterMs: 2000 })).toBe(false)
  })

  it('does not poll before the first answer', () => {
    expect(nextPoll(undefined)).toBe(false)
  })
})
