import { useState } from 'react'
import { ErrorState } from '@/components/shared/States'
import { Button } from '@/components/ui/button'
import { Progress } from '@/components/ui/progress'
import type { CrawlStatus } from '@/types/api'
import { Panel } from '../sites/Panel'
import { NewCrawlDialog } from './NewCrawlDialog'
import { PageResultCard } from './PageResultCard'
import { describeCrawl, type CrawlView } from './crawl-status'
import { useCrawlStatus } from './useCrawlStatus'

function PageFailed({ crawl, error }: { crawl: CrawlStatus; error: string }) {
  const [retrying, setRetrying] = useState(false)
  return (
    <Panel title="The page was not fetched" kicker="Result">
      <p role="alert" className="m-0 text-[13px] text-signal-ink">
        {error}
      </p>
      <div>
        <Button variant="outline" size="sm" onClick={() => setRetrying(true)}>
          Try again
        </Button>
      </div>
      <NewCrawlDialog open={retrying} onOpenChange={setRetrying} initialUrl={crawl.url} initialMode="page" />
    </Panel>
  )
}

function ViewBody({ crawl, view }: { crawl: CrawlStatus; view: CrawlView }) {
  switch (view.kind) {
    case 'page-result':
      return <PageResultCard result={view.result} />
    case 'page-failed':
      return <PageFailed crawl={crawl} error={view.error} />
    case 'page-pending':
      return <p className="m-0 text-[13px] text-muted-foreground">Fetching the page…</p>
    case 'site':
      return view.line ? <p className="m-0 text-[13px] text-muted-foreground">{view.line}</p> : null
    case 'progress':
      return <ProgressLine line={view.line} percent={view.percent} />
  }
}

function ProgressLine({ line, percent }: { line: string; percent: number | null }) {
  return (
    <div className="flex flex-col gap-2">
      <p className="m-0 text-[13px] text-muted-foreground">{line}</p>
      {percent === null ? null : <Progress value={percent} aria-label={line} />}
    </div>
  )
}

export function CrawlModeSection({ token, paused }: { token: string; paused: boolean }) {
  const status = useCrawlStatus(token, paused)
  if (status.isError) {
    return <ErrorState error={status.error} onRetry={() => void status.refetch()} />
  }
  if (!status.data) {
    return null
  }
  const crawl = status.data.status
  return <ViewBody crawl={crawl} view={describeCrawl(crawl)} />
}
