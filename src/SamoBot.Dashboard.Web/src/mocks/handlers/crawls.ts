import { http, HttpResponse } from 'msw'
import type { Crawl, CrawlContent, CrawledPage, StartCrawlRequest } from '@/types/api'
import { ago, json, MINUTE, notFound } from '../util'

const PAGE: CrawledPage = {
  url: 'https://example.com/docs',
  canonicalUrl: null,
  title: 'Example docs',
  description: 'Getting started with the example.',
  language: 'en',
  statusCode: 200,
  fetchedAt: ago(4 * MINUTE),
  contentHash: 'a'.repeat(64),
  truncated: false,
  markdown: '# Example docs\n\nGetting started.\n\n- Install\n- Configure\n- Run\n',
}

function crawl(id: string, url: string, status: Crawl['status']): Crawl {
  const done = status !== 'running' && status !== 'seeding'
  return {
    id,
    status,
    done,
    conversationId: crypto.randomUUID(),
    url,
    scope: 'site',
    maxPages: 100,
    maxDepth: 5,
    progress: { discovered: 12, queued: done ? 0 : 7, fetched: 5, pages: 4, failed: 0, excluded: 1, excludedBy: { robots: 1 } },
    error: status === 'failed' ? 'robots.txt does not allow this URL.' : null,
    createdAt: ago(5 * MINUTE),
    startedAt: ago(5 * MINUTE),
    completedAt: done ? ago(MINUTE) : null,
    expiresAt: ago(-7 * 24 * 60 * MINUTE),
    links: { self: `/v1/crawls/${id}`, content: `/v1/crawls/${id}/content` },
  }
}

const crawls: Crawl[] = [
  crawl('0193b2a4-0000-7000-8000-000000000001', 'https://example.com/docs', 'running'),
  crawl('0193b2a4-0000-7000-8000-000000000002', 'https://example.org/', 'completed'),
  crawl('0193b2a4-0000-7000-8000-000000000003', 'https://blocked.example/', 'failed'),
]

const find = (id: unknown) => crawls.find((item) => item.id === id)

export const crawlsHandlers = [
  http.get('*/api/v1/crawls', () => json({ items: crawls, nextCursor: null })),
  http.post('*/api/v1/crawls', async ({ request }) => {
    const body = (await request.json()) as StartCrawlRequest
    const created = { ...crawl(crypto.randomUUID(), body.url, 'running'), scope: body.scope }
    crawls.unshift(created)
    return json(created, 202)
  }),
  http.get('*/api/v1/crawls/:id', ({ params }) => {
    const found = find(params.id)
    return found ? json(found) : notFound()
  }),
  http.get('*/api/v1/crawls/:id/content', ({ params }) => {
    const found = find(params.id)
    if (!found) {
      return notFound()
    }
    const content: CrawlContent = { id: found.id, status: found.status, done: found.done, pages: 1, items: [PAGE], nextCursor: null }
    return json(content)
  }),
  http.delete('*/api/v1/crawls/:id', ({ params }) => {
    const found = find(params.id)
    if (!found) {
      return new HttpResponse(null, { status: 404 })
    }
    Object.assign(found, { status: 'cancelled', done: true, completedAt: new Date().toISOString() })
    return json(found)
  }),
]
