import { renderHook, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { Providers } from '@/test/Providers'
import { statusOf } from './statusFixture'
import { useCrawlStatus } from './useCrawlStatus'

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('useCrawlStatus', () => {
  it('polls at the Retry-After interval and stops once the crawl is done', async () => {
    const replies = [
      Response.json(statusOf('spider'), { headers: { 'Retry-After': '0.05' } }),
      Response.json(statusOf('spider', { status: 'completed', done: true })),
    ]
    const fetchMock = vi.fn(() => Promise.resolve(replies.shift() ?? Response.json(statusOf('spider', { done: true }))))
    vi.stubGlobal('fetch', fetchMock)
    const { result } = renderHook(() => useCrawlStatus('t'), { wrapper: Providers })
    await waitFor(() => expect(result.current.data?.status.done).toBe(true))
    expect(fetchMock).toHaveBeenCalledTimes(2)
    await new Promise((resolve) => setTimeout(resolve, 300))
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })
})
