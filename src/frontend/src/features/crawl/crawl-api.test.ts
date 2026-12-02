import { afterEach, describe, expect, it, vi } from 'vitest'
import { createCrawl, fetchCrawlModes, fetchCrawlStatus } from './crawl-api'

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

  it('shows every field problem of a validation answer together', async () => {
    const errors = { url: ['Seed URL 1: only http and https URLs are allowed.'], linkLimit: ['The linkLimit cannot be changed in the page mode.'] }
    const problem = { title: 'One or more validation errors occurred.', status: 400, errors }
    vi.stubGlobal('fetch', () => Promise.resolve(Response.json(problem, { status: 400 })))
    await expect(createCrawl({ mode: 'page', url: 'ftp://x', useJsRendering: false })).rejects.toThrow(
      'Seed URL 1: only http and https URLs are allowed. The linkLimit cannot be changed in the page mode.',
    )
  })
})

describe('fetchCrawlModes', () => {
  it('reads the limits and the modes of the server', async () => {
    const modes = { limits: { maxUrlsPerJob: 50_000, maxLinkLimit: 10_000, maxDepth: 10 }, modes: [] }
    const fetchMock = vi.fn(() => Promise.resolve(Response.json(modes)))
    vi.stubGlobal('fetch', fetchMock)
    await expect(fetchCrawlModes()).resolves.toEqual(modes)
    expect((fetchMock.mock.calls[0] as unknown as [string])[0]).toMatch(/\/api\/v1\/crawl-modes$/)
  })
})

describe('fetchCrawlStatus', () => {
  it('reads Retry-After as milliseconds', async () => {
    vi.stubGlobal('fetch', () => Promise.resolve(Response.json({ done: false }, { headers: { 'Retry-After': '3' } })))
    const reply = await fetchCrawlStatus('t')
    expect(reply.retryAfterMs).toBe(3000)
  })
})
