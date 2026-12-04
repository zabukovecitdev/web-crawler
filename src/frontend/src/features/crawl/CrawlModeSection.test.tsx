import { screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { renderWithProviders, stubApi } from '@/test/render'
import type { CrawlStatus } from '@/types/api'
import { CrawlModeSection } from './CrawlModeSection'
import { RESULT, statusOf } from './statusFixture'

function show(status: CrawlStatus) {
  stubApi({
    'GET /api/v1/crawls/t': () => Response.json(status),
    'GET /api/v1/pages/9/markdown': () => new Response('# Hello', { headers: { 'Content-Type': 'text/markdown' } }),
  })
  renderWithProviders(<CrawlModeSection token="t" paused={false} />)
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('CrawlModeSection', () => {
  it('shows the result card of a finished page crawl', async () => {
    show(statusOf('page', { status: 'completed', done: true, result: RESULT }))
    expect(await screen.findByRole('heading', { name: 'Example' })).toBeTruthy()
    expect(screen.getByText('Indexed')).toBeTruthy()
    expect((screen.getByRole('button', { name: 'Download .md' }) as HTMLButtonElement).disabled).toBe(false)
  })

  it('shows the sitemap line of a site crawl', async () => {
    show(statusOf('site', { sitemap: { found: true, urls: 1240 } }))
    expect(await screen.findByText(/Sitemap: 1\D240 URLs/)).toBeTruthy()
  })

  it('shows the progress of a crawl against its limit', async () => {
    show(statusOf('spider', { limit: 500, counts: { ...statusOf('spider').counts, discovered: 250 } }))
    expect(await screen.findByText('250 of 500 links')).toBeTruthy()
    expect(screen.getByRole('progressbar', { name: '250 of 500 links' })).toBeTruthy()
  })

  it('shows the reason when a page crawl failed', async () => {
    show(statusOf('page', { status: 'failed', done: true, error: 'robots.txt disallows this page' }))
    expect((await screen.findByRole('alert')).textContent).toContain('robots.txt disallows this page')
  })
})
