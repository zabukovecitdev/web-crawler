import { http, HttpResponse } from 'msw'
import type { CrawlModeInfo, CrawlOverridable, CrawlSettings, CrawlStarted, CreateCrawlRequest } from '@/types/api'
import { JOBS } from '../data/crawl'
import { crawlStatusOf, trackCrawl } from '../data/crawls'
import { CRAWL_MODES, modeOf } from '../data/crawlModes'
import { json, notFound } from '../util'
import { createJob, seedProblem, validationProblem } from './crawl'

type Range = [number, number]

function overrideProblem(mode: CrawlModeInfo | undefined, field: CrawlOverridable, value: number | boolean | undefined, range?: Range): string | null {
  if (value === undefined || !mode) {
    return null
  }
  if (!mode.overridable.includes(field)) {
    return `The ${field} cannot be changed in the ${mode.name} mode.`
  }
  const outside = typeof value === 'number' && range && (value < range[0] || value > range[1])
  return outside ? `The ${field} must be between ${range[0]} and ${range[1]}.` : null
}

function requestProblems(body: CreateCrawlRequest): Record<string, string[]> {
  const mode = modeOf(body.mode)
  const { limits, modes } = CRAWL_MODES
  const found: [string, string | null][] = [
    ['mode', mode ? null : `The mode must be one of: ${modes.map((item) => item.name).join(', ')}.`],
    ['url', seedProblem(body.url)],
    ['linkLimit', overrideProblem(mode, 'linkLimit', body.linkLimit, [1, limits.maxLinkLimit])],
    ['maxDepth', overrideProblem(mode, 'maxDepth', body.maxDepth, [0, limits.maxDepth])],
    ['followExternalLinks', overrideProblem(mode, 'followExternalLinks', body.followExternalLinks)],
  ]
  return Object.fromEntries(found.flatMap(([field, problem]) => (problem === null ? [] : [[field, [problem]]])))
}

function settingsFor(mode: CrawlModeInfo, body: CreateCrawlRequest): CrawlSettings {
  const { settings } = mode
  const cap = CRAWL_MODES.limits.maxUrlsPerJob
  return {
    ...settings,
    maxDepth: body.maxDepth ?? settings.maxDepth,
    maxUrls: Math.min(body.linkLimit ?? settings.maxUrls ?? cap, cap),
    followExternalLinks: body.followExternalLinks ?? settings.followExternalLinks,
  }
}

function startCrawl(mode: CrawlModeInfo, body: CreateCrawlRequest): CrawlStarted {
  const request = { seedUrls: [body.url], useJsRendering: body.useJsRendering, startImmediately: true }
  const job = createJob(request, mode.name, settingsFor(mode, body))
  trackCrawl(job.token)
  const status = mode.settings.seedFromSitemap ? 'discovering' : 'running'
  return { token: job.token, jobId: job.id, mode: mode.name, status, statusUrl: `/api/v1/crawls/${job.token}` }
}

export const crawlsHandlers = [
  http.get('*/api/v1/crawl-modes', () => json(CRAWL_MODES)),
  http.post('*/api/v1/crawls', async ({ request }) => {
    const body = (await request.json()) as CreateCrawlRequest
    const errors = requestProblems(body)
    const mode = modeOf(body.mode)
    if (Object.keys(errors).length > 0 || !mode) {
      return validationProblem(errors)
    }
    const started = startCrawl(mode, body)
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
