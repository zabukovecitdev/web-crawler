import { ToneBadge } from '@/components/shared/StatusBadge'
import type { CrawlStatus } from '@/types/api'
import { statusLook } from './crawl-format'

export function CrawlStatusBadge({ status }: { status: CrawlStatus }) {
  const look = statusLook(status)
  return (
    <ToneBadge tone={look.tone} live={look.live}>
      {look.word}
    </ToneBadge>
  )
}
