import { StatCard } from '@/components/shared/StatCard'
import { Card } from '@/components/ui/card'
import { formatNumber } from '@/lib/format'
import type { Crawl } from '@/types/api'
import { excludedRows } from './crawl-format'

export function ProgressCards({ crawl }: { crawl: Crawl }) {
  const progress = crawl.progress
  return (
    <div className="grid grid-cols-2 gap-4 lg:grid-cols-4">
      <StatCard kicker="Pages" value={formatNumber(progress.pages)} note={`of at most ${formatNumber(crawl.maxPages)}`} />
      <StatCard kicker="Fetched" value={formatNumber(progress.fetched)} note={`${formatNumber(progress.discovered)} discovered`} />
      <StatCard kicker="Queued" value={formatNumber(progress.queued)} />
      <StatCard kicker="Failed or excluded" value={formatNumber(progress.failed + progress.excluded)} note={`${formatNumber(progress.failed)} failed`} />
    </div>
  )
}

export function ExcludedCard({ excludedBy }: { excludedBy: Record<string, number> }) {
  const rows = excludedRows(excludedBy)
  if (rows.length === 0) {
    return null
  }
  return (
    <Card className="flex flex-col gap-2 p-5 shadow-zb-1">
      <p className="label">Why pages were left out</p>
      <ul className="m-0 flex list-none flex-col gap-1 p-0">
        {rows.map((row) => (
          <li key={row.reason} className="flex justify-between gap-4 text-[13px]">
            <span>{row.reason}</span>
            <span className="readout">{formatNumber(row.count)}</span>
          </li>
        ))}
      </ul>
    </Card>
  )
}
