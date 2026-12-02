import { apiFetchResponse } from '@/lib/api'
import type { CrawlResult } from '@/types/api'

const REVOKE_DELAY_MS = 10_000

export function markdownFileName(pageId: number): string {
  return `page-${pageId}.md`
}

export async function downloadMarkdown(result: CrawlResult): Promise<void> {
  const res = await apiFetchResponse(result.markdownUrl, { headers: { Accept: 'text/markdown' } })
  const url = URL.createObjectURL(await res.blob())
  const link = document.createElement('a')
  link.href = url
  link.download = markdownFileName(result.pageId)
  link.click()
  setTimeout(() => URL.revokeObjectURL(url), REVOKE_DELAY_MS)
}
