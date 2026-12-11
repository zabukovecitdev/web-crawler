import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { renderWithProviders, stubApi } from '@/test/render'
import type { CrawlSummary } from '@/types/api'
import { CrawlsPage } from './CrawlsPage'

const SUMMARY: CrawlSummary = {
  id: '0193b2a4-0000-7000-8000-000000000001',
  status: 'running',
  done: false,
  conversationId: 'c-1',
  url: 'https://example.com/docs',
  scope: 'site',
  maxPages: 100,
  maxDepth: 5,
  error: null,
  createdAt: '2026-12-11T10:00:00Z',
  completedAt: null,
  links: { self: '/v1/crawls/x', content: '/v1/crawls/x/content' },
}

afterEach(() => vi.unstubAllGlobals())

describe('CrawlsPage', () => {
  it('lists the crawls with their status', async () => {
    stubApi({ 'GET /api/v1/crawls': () => Response.json({ items: [SUMMARY], nextCursor: null }) })

    renderWithProviders(<CrawlsPage />)

    expect(await screen.findByRole('link', { name: 'https://example.com/docs' })).toBeTruthy()
    expect(screen.getByText('Crawling')).toBeTruthy()
    expect(screen.getByText('Whole site')).toBeTruthy()
  })

  it('says so when there are no crawls', async () => {
    stubApi({ 'GET /api/v1/crawls': () => Response.json({ items: [], nextCursor: null }) })

    renderWithProviders(<CrawlsPage />)

    expect(await screen.findByText('No crawls yet')).toBeTruthy()
  })
})

describe('NewCrawlDialog', () => {
  it('starts a whole-site crawl with a fresh conversation id', async () => {
    const posted: unknown[] = []
    stubApi({
      'GET /api/v1/crawls': () => Response.json({ items: [], nextCursor: null }),
      'POST /api/v1/crawls': async (request) => {
        posted.push(await request.json())
        return Response.json({ ...SUMMARY, progress: {} }, { status: 202 })
      },
    })
    const user = userEvent.setup()
    renderWithProviders(<CrawlsPage />)

    await user.click(await screen.findByRole('button', { name: /New crawl/ }))
    await user.type(screen.getByLabelText('URL'), 'https://example.com/docs')
    await user.click(screen.getByRole('radio', { name: 'Whole site' }))
    await user.type(screen.getByLabelText('Max pages'), '20')
    await user.click(screen.getByRole('button', { name: 'Start crawl' }))

    await waitFor(() => expect(posted).toHaveLength(1))
    expect(posted[0]).toMatchObject({ url: 'https://example.com/docs', scope: 'site', maxPages: 20 })
    expect((posted[0] as { conversationId: string }).conversationId).toMatch(/^[0-9a-f-]{36}$/)
  })

  it('shows the reason when the server refuses the crawl', async () => {
    stubApi({
      'GET /api/v1/crawls': () => Response.json({ items: [], nextCursor: null }),
      'POST /api/v1/crawls': () =>
        Response.json({ title: 'One or more validation errors occurred.', errors: { url: ['The URL must use http or https.'] } }, { status: 400 }),
    })
    const user = userEvent.setup()
    renderWithProviders(<CrawlsPage />)

    await user.click(await screen.findByRole('button', { name: /New crawl/ }))
    await user.type(screen.getByLabelText('URL'), 'https://example.com/')
    await user.click(screen.getByRole('button', { name: 'Start crawl' }))

    expect((await screen.findByRole('alert')).textContent).toBe('The URL must use http or https.')
  })
})
