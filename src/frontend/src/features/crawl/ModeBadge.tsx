import { Badge } from '@/components/ui/badge'
import { modeIcon, modeTitle } from './crawl-modes'
import { useCrawlModes } from './useCrawlModes'

export function ModeBadge({ mode }: { mode: string }) {
  const modes = useCrawlModes()
  const Icon = modeIcon(mode)
  return (
    <Badge variant="outline">
      <Icon aria-hidden className="h-3.5 w-3.5" />
      {modeTitle(mode, modes.data?.modes)}
    </Badge>
  )
}
