import { http, HttpResponse } from 'msw'
import type { CrawlJobAction, CrawlJobDto, CrawlSettings, CreateCrawlJobRequest } from '@/types/api'
import { JOBS, NO_LINKS, progressOf, recentEvents } from '../data/crawl'
import { LEGACY_SETTINGS } from '../data/crawlModes'
import { ago, json, noContent, notFound } from '../util'

const STATUS_AFTER: Record<CrawlJobAction, CrawlJobDto['status']> = {
  start: 'Running',
  pause: 'Paused',
  cancel: 'Cancelled',
  recrawl: 'Running',
  'retry-failed': 'Running',
  reprocess: 'Running',
}

function findJob(id: unknown): CrawlJobDto | undefined {
  return JOBS.find((job) => job.id === Number(id))
}

export function createJob(request: CreateCrawlJobRequest, mode = 'custom', preset?: CrawlSettings): CrawlJobDto {
  const [seed] = request.seedUrls
  const settings = preset ?? { ...LEGACY_SETTINGS, maxDepth: request.maxDepth ?? 5, maxUrls: request.maxUrls ?? 5000 }
  const job: CrawlJobDto = {
    id: Math.max(...JOBS.map((j) => j.id)) + 1,
    token: crypto.randomUUID(),
    mode,
    status: request.startImmediately ? 'Running' : 'Draft',
    host: new URL(seed).host,
    seedUrls: request.seedUrls,
    maxDepth: settings.maxDepth,
    maxUrls: settings.maxUrls,
    settings,
    useJsRendering: request.useJsRendering ?? false,
    createdAt: ago(0),
    startedAt: request.startImmediately ? ago(0) : null,
    completedAt: null,
    links: NO_LINKS,
  }
  JOBS.unshift(job)
  return job
}

const PRIVATE_HOST = /^(localhost|127\.|10\.|192\.168\.|169\.254\.)/

export function seedProblem(seed: string | undefined): string | null {
  try {
    const url = new URL(seed ?? '')
    if (url.protocol !== 'http:' && url.protocol !== 'https:') {
      return 'Seed URLs must use http or https.'
    }
    return PRIVATE_HOST.test(url.hostname) ? 'Seed URLs must not point to a private or loopback address.' : null
  } catch {
    return 'Seed URLs must be absolute http or https addresses.'
  }
}

export function validationProblem(errors: Record<string, string[]>): Response {
  const body = { type: 'https://tools.ietf.org/html/rfc9110#section-15.5.1', title: 'One or more validation errors occurred.', status: 400, errors }
  return HttpResponse.json(body, { status: 400 })
}

export const crawlHandlers = [
  http.get('*/api/v1/crawl-jobs', ({ request }) => {
    const limit = Number(new URL(request.url).searchParams.get('limit') ?? 50)
    return json(JOBS.slice(0, limit))
  }),
  http.post('*/api/v1/crawl-jobs', async ({ request }) => {
    const body = (await request.json()) as CreateCrawlJobRequest
    const problem = seedProblem(body.seedUrls?.[0])
    return problem ? validationProblem({ seedUrls: [problem] }) : json(createJob(body), 201)
  }),
  http.get('*/api/v1/crawl-jobs/:id', ({ params }) => {
    const job = findJob(params.id)
    return job ? json(job) : notFound()
  }),
  http.post('*/api/v1/crawl-jobs/:id/actions', async ({ params, request }) => {
    const job = findJob(params.id)
    if (!job) {
      return notFound()
    }
    const { action } = (await request.json()) as { action: CrawlJobAction }
    job.status = STATUS_AFTER[action]
    return noContent()
  }),
  http.get('*/api/v1/crawl-jobs/:id/links', () => json({ total: 0, items: [] })),
  http.post('*/api/v1/crawl-jobs/:id/links/:linkId/recrawl', () => noContent()),
  http.get('*/api/v1/crawl-jobs/:id/progress', ({ params }) => {
    const job = findJob(params.id)
    return job ? json(progressOf(job)) : notFound()
  }),
  http.get('*/api/v1/crawl-jobs/:id/events', ({ params, request }) => {
    const query = new URL(request.url).searchParams
    const after = query.get('after')
    const limit = Math.min(Math.max(Number(query.get('limit') ?? 100), 1), 500)
    return json(recentEvents(Number(params.id), after === null ? undefined : Math.max(Number(after), 0), limit))
  }),
]
