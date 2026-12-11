export type Me = { userId: string; name: string; email: string | null; pictureUrl: string | null }
export type GoogleSignInRequest = { credential: string }

export type CrawlStatus = 'seeding' | 'running' | 'completed' | 'failed' | 'cancelled'
export type CrawlScope = 'page' | 'site'

export type CrawlLinks = { self: string; content: string }

export type CrawlSummary = {
  id: string
  status: CrawlStatus
  done: boolean
  conversationId: string
  url: string
  scope: CrawlScope
  maxPages: number
  maxDepth: number
  error: string | null
  createdAt: string
  completedAt: string | null
  links: CrawlLinks
}

export type CrawlList = { items: CrawlSummary[]; nextCursor: string | null }

export type CrawlProgress = {
  discovered: number
  queued: number
  fetched: number
  pages: number
  failed: number
  excluded: number
  excludedBy: Record<string, number>
}

export type Crawl = {
  id: string
  status: CrawlStatus
  done: boolean
  conversationId: string
  url: string
  scope: CrawlScope
  maxPages: number
  maxDepth: number
  progress: CrawlProgress
  error: string | null
  createdAt: string
  startedAt: string | null
  completedAt: string | null
  expiresAt: string
  links: CrawlLinks
}

export type CrawledPage = {
  url: string
  canonicalUrl: string | null
  title: string
  description: string
  language: string
  statusCode: number
  fetchedAt: string
  contentHash: string
  truncated: boolean
  markdown: string
}

export type CrawlContent = {
  id: string
  status: CrawlStatus
  done: boolean
  pages: number
  items: CrawledPage[]
  nextCursor: string | null
}

export type StartCrawlRequest = {
  conversationId: string
  url: string
  scope: CrawlScope
  maxPages?: number
  maxDepth?: number
}
