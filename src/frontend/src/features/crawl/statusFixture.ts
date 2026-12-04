import { jobSettings } from '@/mocks/data/crawlModes'
import type { CrawlResult, CrawlStatus } from '@/types/api'

export const RESULT: CrawlResult = {
  pageId: 9,
  finalUrl: 'https://www.example.com/',
  title: 'Example',
  statusCode: 200,
  indexed: true,
  notIndexedReason: null,
  markdownUrl: '/api/v1/pages/9/markdown',
  contentUrl: '/api/v1/pages/9/content',
}

export function statusOf(mode: string, patch: Partial<CrawlStatus> = {}): CrawlStatus {
  return {
    token: 't',
    jobId: 1,
    mode,
    url: 'https://example.com/',
    status: 'running',
    done: false,
    createdAt: '2026-12-01T10:00:00Z',
    startedAt: null,
    completedAt: null,
    counts: { discovered: 0, fetched: 0, stored: 0, indexed: 0, failed: 0, skipped: 0 },
    limit: null,
    settings: jobSettings(mode, null, null),
    sitemap: null,
    result: null,
    error: null,
    ...patch,
  }
}
