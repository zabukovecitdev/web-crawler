import { Badge } from '@/components/ui/badge'
import { modeInfo, modeLabel } from './crawl-modes'

export function ModeBadge({ mode }: { mode: string }) {
  const Icon = modeInfo(mode)?.icon
  return (
    <Badge variant="outline">
      {Icon ? <Icon aria-hidden className="h-3.5 w-3.5" /> : null}
      {modeLabel(mode)}
    </Badge>
  )
}
