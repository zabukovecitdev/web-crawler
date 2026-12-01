import { Badge } from '@/components/ui/badge'
import type { CrawlMode } from '@/types/api'
import { modeInfo } from './crawl-modes'

export function ModeBadge({ mode }: { mode: CrawlMode }) {
  const info = modeInfo(mode)
  if (!info) {
    return null
  }
  const { icon: Icon, title } = info
  return (
    <Badge variant="outline">
      <Icon aria-hidden className="h-3.5 w-3.5" />
      {title}
    </Badge>
  )
}
