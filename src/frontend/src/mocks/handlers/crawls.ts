import { http, HttpResponse } from 'msw'
import type { CrawlMode, CrawlStarted, CreateCrawlRequest } from '@/types/api'
import { JOBS } from '../data/crawl'
import { crawlStatusOf, trackCrawl } from '../data/crawls'
import { json, notFound } from '../util'
import { badRequest, createJob, seedProblem } from './crawl'

const MODES: CrawlMode[] = ['page', 'site', 'spider']

function requestProblem(body: CreateCrawlRequest): string | null {
  if (!MODES.includes(body.mode)) {
    return 'Unknown crawl mode.'
  }
  if (body.linkLimit !== undefined && (body.linkLimit < 1 || body.linkLimit > 10_000)) {
    return 'The linkLimit must be between 1 and 10000.'
  }
  if (body.maxDepth !== undefined && (body.maxDepth < 0 || body.maxDepth > 10)) {
    return 'The maxDepth must be between 0 and 10.'
  }
  return seedProblem(body.url)
}

function startCrawl(body: CreateCrawlRequest): CrawlStarted {
  const job = createJob({
    seedUrls: [body.url],
    maxDepth: body.mode === 'page' ? 0 : body.maxDepth,
    maxUrls: body.linkLimit,
    useJsRendering: body.useJsRendering,
    startImmediately: true,
  })
  job.mode = body.mode
  trackCrawl(job.token)
  return { token: job.token, jobId: job.id, mode: body.mode, status: body.mode === 'site' ? 'discovering' : 'running', statusUrl: `/api/v1/crawls/${job.token}` }
}

export const crawlsHandlers = [
  http.post('*/api/v1/crawls', async ({ request }) => {
    const body = (await request.json()) as CreateCrawlRequest
    const problem = requestProblem(body)
    if (problem) {
      return badRequest(problem)
    }
    const started = startCrawl(body)
    return HttpResponse.json(started, { status: 202, headers: { Location: started.statusUrl } })
  }),
  http.get('*/api/v1/crawls/:token', ({ params }) => {
    const job = JOBS.find((item) => item.token === params.token)
    if (!job) {
      return notFound()
    }
    const status = crawlStatusOf(job)
    return json(status, 200, status.done ? undefined : { 'Retry-After': '2' })
  }),
]
