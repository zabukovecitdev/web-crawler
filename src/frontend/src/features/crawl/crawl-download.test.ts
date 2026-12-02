import { afterEach, describe, expect, it, vi } from 'vitest'
import type { CrawlResult } from '@/types/api'
import { downloadMarkdown, markdownFileName } from './crawl-download'

const RESULT: CrawlResult = {
  pageId: 42,
  finalUrl: 'https://example.com/',
  title: null,
  statusCode: 200,
  indexed: true,
  notIndexedReason: null,
  markdownUrl: '/api/v1/pages/42/markdown',
  contentUrl: '/api/v1/pages/42/content',
}

afterEach(() => {
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

describe('markdownFileName', () => {
  it('names the file after the page id', () => {
    expect(markdownFileName(42)).toBe('page-42.md')
  })
})

describe('downloadMarkdown', () => {
  it('fetches the markdown URL and saves it as page-{id}.md', async () => {
    const link = { href: '', download: '', click: vi.fn() }
    const fetchMock = vi.fn((path: string) => Promise.resolve(new Response(path)))
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('document', { createElement: () => link })
    const revoke = vi.fn()
    vi.useFakeTimers()
    vi.stubGlobal('URL', { createObjectURL: () => 'blob:x', revokeObjectURL: revoke })
    await downloadMarkdown(RESULT)
    expect(fetchMock.mock.calls[0][0]).toMatch(/\/api\/v1\/pages\/42\/markdown$/)
    expect(link.download).toBe('page-42.md')
    expect(link.click).toHaveBeenCalledOnce()
    expect(revoke).not.toHaveBeenCalled()
    vi.runAllTimers()
    expect(revoke).toHaveBeenCalledWith('blob:x')
  })
})
