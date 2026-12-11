import { apiFetch, queryString } from '@/lib/api'
import type { Crawl, CrawlContent, CrawlList, StartCrawlRequest } from '@/types/api'

const BASE = '/api/v1/crawls'

export const crawlsKey = ['crawls'] as const

export const crawlKey = (id: string) => ['crawl', id] as const

export const contentKey = (id: string) => ['crawl', id, 'content'] as const

export function listCrawls(cursor?: string | null): Promise<CrawlList> {
  return apiFetch<CrawlList>(`${BASE}${queryString({ cursor, limit: 25 })}`)
}

export function startCrawl(request: StartCrawlRequest): Promise<Crawl> {
  return apiFetch<Crawl>(BASE, { method: 'POST', body: JSON.stringify(request) })
}

export function getCrawl(id: string): Promise<Crawl> {
  return apiFetch<Crawl>(`${BASE}/${encodeURIComponent(id)}`)
}

export function getContent(id: string, cursor?: string | null): Promise<CrawlContent> {
  return apiFetch<CrawlContent>(`${BASE}/${encodeURIComponent(id)}/content${queryString({ cursor, limit: 10 })}`)
}

export function cancelCrawl(id: string): Promise<Crawl> {
  return apiFetch<Crawl>(`${BASE}/${encodeURIComponent(id)}`, { method: 'DELETE' })
}
