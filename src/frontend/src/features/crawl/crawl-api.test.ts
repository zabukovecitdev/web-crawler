import { afterEach, describe, expect, it, vi } from 'vitest'
import { createCrawl, fetchCrawlStatus } from './crawl-api'

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('createCrawl', () => {
  it('posts the request to the crawls endpoint and returns the token', async () => {
    const started = { token: 't', jobId: 7, mode: 'page', status: 'running', statusUrl: '/api/v1/crawls/t' }
    const fetchMock = vi.fn(() => Promise.resolve(Response.json(started, { status: 202 })))
    vi.stubGlobal('fetch', fetchMock)
    const request = { mode: 'page', url: 'https://example.com', useJsRendering: false } as const
    await expect(createCrawl(request)).resolves.toEqual(started)
    const [path, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit]
    expect(path).toMatch(/\/api\/v1\/crawls$/)
    expect(init.method).toBe('POST')
    expect(init.body).toBe(JSON.stringify(request))
  })

  it('shows the problem detail when the server answers 400', async () => {
    const problem = { title: 'Invalid crawl', detail: 'Seed URLs must use http or https.', status: 400 }
    vi.stubGlobal('fetch', () => Promise.resolve(Response.json(problem, { status: 400 })))
    await expect(createCrawl({ mode: 'site', url: 'ftp://x', useJsRendering: false })).rejects.toThrow('Seed URLs must use http or https.')
  })
})

describe('fetchCrawlStatus', () => {
  it('reads Retry-After as milliseconds', async () => {
    vi.stubGlobal('fetch', () => Promise.resolve(Response.json({ done: false }, { headers: { 'Retry-After': '3' } })))
    const reply = await fetchCrawlStatus('t')
    expect(reply.retryAfterMs).toBe(3000)
  })
})
