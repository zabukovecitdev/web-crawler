import type { Tone } from '@/components/shared/status'
import type { CrawlScope, CrawlStatus, StartCrawlRequest } from '@/types/api'

export type StatusLook = { tone: Tone; word: string; live: boolean }

const LOOKS: Record<CrawlStatus, StatusLook> = {
  seeding: { tone: 'neutral', word: 'Reading sitemaps', live: true },
  running: { tone: 'success', word: 'Crawling', live: true },
  completed: { tone: 'neutral', word: 'Completed', live: false },
  cancelled: { tone: 'neutral', word: 'Cancelled', live: false },
  failed: { tone: 'signal', word: 'Failed', live: false },
}

export function statusLook(status: CrawlStatus): StatusLook {
  return LOOKS[status] ?? { tone: 'neutral', word: status, live: false }
}

export function scopeWord(scope: CrawlScope): string {
  return scope === 'site' ? 'Whole site' : 'Single page'
}

const REASONS: Record<string, string> = {
  robots: 'Blocked by robots.txt',
  'not-text': 'Not text',
  empty: 'Empty page',
  noarchive: 'Asked not to be archived',
  noindex: 'Asked not to be indexed',
  'canonical-elsewhere': 'Canonical is another page',
}

export function reasonWord(reason: string): string {
  if (reason.startsWith('http-')) {
    return `HTTP ${reason.slice(5)}`
  }
  return REASONS[reason] ?? reason
}

export function excludedRows(excludedBy: Record<string, number>): { reason: string; count: number }[] {
  return Object.entries(excludedBy)
    .map(([reason, count]) => ({ reason: reasonWord(reason), count }))
    .sort((a, b) => b.count - a.count || a.reason.localeCompare(b.reason))
}

export function newConversationId(): string {
  return crypto.randomUUID()
}

export type CrawlForm = { url: string; scope: CrawlScope; maxPages: string; maxDepth: string }

function wholeNumber(text: string): number | undefined {
  const value = Number.parseInt(text, 10)
  return Number.isFinite(value) ? value : undefined
}

export function toRequest(form: CrawlForm, conversationId: string): StartCrawlRequest {
  const request: StartCrawlRequest = { conversationId, url: form.url.trim(), scope: form.scope }
  if (form.scope === 'site') {
    request.maxPages = wholeNumber(form.maxPages)
    request.maxDepth = wholeNumber(form.maxDepth)
  }
  return request
}
