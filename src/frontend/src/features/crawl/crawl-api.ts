import { apiFetch, apiFetchResponse, queryString } from '@/lib/api'
import { crawlJobsKey, fetchCrawlJobs } from '@/lib/crawl-jobs'
import type { CrawlEvent, CrawlJobAction, CrawlJobDto, CrawlModes, CrawlProgress, CrawlStarted, CrawlStatus, CreateCrawlRequest, JobLinkDto, JobLinkFilter, Page } from '@/types/api'
import { parseRetryAfter, type StatusReply } from './crawl-status'

export { errorMessage } from '@/lib/api'

export type LinksQuery = { filter: JobLinkFilter; query: string; limit: number; offset: number }

const PAGE_SIZE = 200
const MAX_PAGES = 5
const base = (jobId: number) => `/api/v1/crawl-jobs/${jobId}`

export const crawlKeys = {
  jobs: crawlJobsKey,
  modes: ['crawl', 'modes'] as const,
  job: (jobId: number) => ['crawl', 'job', jobId] as const,
  progress: (jobId: number) => ['crawl', 'job', jobId, 'progress'] as const,
  events: (jobId: number) => ['crawl', 'job', jobId, 'events'] as const,
  status: (token: string) => ['crawl', 'status', token] as const,
  links: (jobId: number, query: LinksQuery) => ['crawl', 'job', jobId, 'links', query] as const,
}

export const fetchJobs = fetchCrawlJobs

export function fetchJob(jobId: number): Promise<CrawlJobDto> {
  return apiFetch<CrawlJobDto>(base(jobId))
}

export function fetchProgress(jobId: number): Promise<CrawlProgress> {
  return apiFetch<CrawlProgress>(`${base(jobId)}/progress`)
}

export function fetchEvents(jobId: number, after?: number): Promise<CrawlEvent[]> {
  return apiFetch<CrawlEvent[]>(`${base(jobId)}/events${queryString({ after, limit: PAGE_SIZE })}`)
}

export async function fetchEventsSince(jobId: number, cursor: number): Promise<CrawlEvent[]> {
  if (cursor <= 0) {
    return fetchEvents(jobId)
  }
  const all: CrawlEvent[] = []
  let after = cursor
  for (let page = 0; page < MAX_PAGES; page += 1) {
    const events = await fetchEvents(jobId, after)
    all.push(...events)
    if (events.length < PAGE_SIZE) {
      break
    }
    after = events[events.length - 1].id
  }
  return all
}

export function createCrawl(request: CreateCrawlRequest): Promise<CrawlStarted> {
  return apiFetch<CrawlStarted>('/api/v1/crawls', { method: 'POST', body: JSON.stringify(request) })
}

export function fetchCrawlModes(): Promise<CrawlModes> {
  return apiFetch<CrawlModes>('/api/v1/crawl-modes')
}

export async function fetchCrawlStatus(token: string): Promise<StatusReply> {
  const res = await apiFetchResponse(`/api/v1/crawls/${token}`)
  return { status: (await res.json()) as CrawlStatus, retryAfterMs: parseRetryAfter(res.headers.get('Retry-After')) }
}

export function sendAction(jobId: number, action: CrawlJobAction): Promise<void> {
  return apiFetch<void>(`${base(jobId)}/actions`, { method: 'POST', body: JSON.stringify({ action }) })
}

export function fetchLinks(jobId: number, query: LinksQuery): Promise<Page<JobLinkDto>> {
  return apiFetch<Page<JobLinkDto>>(`${base(jobId)}/links${queryString(query)}`)
}

export function recrawlLink(jobId: number, linkId: number): Promise<void> {
  return apiFetch<void>(`${base(jobId)}/links/${linkId}/recrawl`, { method: 'POST' })
}
