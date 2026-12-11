import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { stubApi } from '@/test/render'
import type { Crawl, CrawlContent } from '@/types/api'
import { CrawlDetailPage } from './CrawlDetailPage'

const ID = '0193b2a4-0000-7000-8000-000000000001'

const CRAWL: Crawl = {
  id: ID,
  status: 'running',
  done: false,
  conversationId: 'c-1',
  url: 'https://example.com/docs',
  scope: 'site',
  maxPages: 100,
  maxDepth: 5,
  progress: { discovered: 9, queued: 3, fetched: 5, pages: 4, failed: 1, excluded: 2, excludedBy: { robots: 2 } },
  error: null,
  createdAt: '2026-12-11T10:00:00Z',
  startedAt: '2026-12-11T10:00:00Z',
  completedAt: null,
  expiresAt: '2026-12-18T10:00:00Z',
  links: { self: '', content: '' },
}

const CONTENT: CrawlContent = {
  id: ID,
  status: 'running',
  done: false,
  pages: 1,
  nextCursor: null,
  items: [
    {
      url: 'https://example.com/docs',
      canonicalUrl: null,
      title: 'Example docs',
      description: '',
      language: 'en',
      statusCode: 200,
      fetchedAt: '2026-12-11T10:01:00Z',
      contentHash: 'a'.repeat(64),
      truncated: false,
      markdown: '# Hello agents',
    },
  ],
}

function renderPage() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[`/crawls/${ID}`]}>
        <Routes>
          <Route path="/crawls/:crawlId" element={<CrawlDetailPage />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

afterEach(() => vi.unstubAllGlobals())

describe('CrawlDetailPage', () => {
  it('shows the progress, the reasons and the content', async () => {
    stubApi({
      [`GET /api/v1/crawls/${ID}`]: () => Response.json(CRAWL),
      [`GET /api/v1/crawls/${ID}/content`]: () => Response.json(CONTENT),
    })
    const user = userEvent.setup()
    renderPage()

    expect(await screen.findByRole('heading', { name: 'https://example.com/docs' })).toBeTruthy()
    expect(screen.getByText('Blocked by robots.txt')).toBeTruthy()
    expect(await screen.findByText('Example docs')).toBeTruthy()

    await user.click(screen.getByRole('button', { name: 'Rendered' }))
    expect(screen.getByRole('heading', { name: 'Hello agents' })).toBeTruthy()
  })

  it('cancels a running crawl', async () => {
    const fetchMock = stubApi({
      [`GET /api/v1/crawls/${ID}`]: () => Response.json(CRAWL),
      [`GET /api/v1/crawls/${ID}/content`]: () => Response.json(CONTENT),
      [`DELETE /api/v1/crawls/${ID}`]: () => Response.json({ ...CRAWL, status: 'cancelled', done: true }),
    })
    const user = userEvent.setup()
    renderPage()

    await user.click(await screen.findByRole('button', { name: 'Cancel crawl' }))

    await waitFor(() => expect(screen.queryByRole('button', { name: 'Cancel crawl' })).toBeNull())
    expect(screen.getByText('Cancelled')).toBeTruthy()
    const methods = fetchMock.mock.calls.map(([input, init]) => new Request(input, init).method)
    expect(methods).toContain('DELETE')
  })

  it('shows why a failed crawl has no content', async () => {
    const failed = { ...CRAWL, status: 'failed' as const, done: true, error: 'robots.txt does not allow this URL.' }
    stubApi({
      [`GET /api/v1/crawls/${ID}`]: () => Response.json(failed),
      [`GET /api/v1/crawls/${ID}/content`]: () => Response.json({ ...CONTENT, status: 'failed', done: true, items: [] }),
    })
    renderPage()

    expect(await screen.findByText('No content')).toBeTruthy()
    expect(screen.getAllByText('robots.txt does not allow this URL.').length).toBeGreaterThan(0)
  })
})
