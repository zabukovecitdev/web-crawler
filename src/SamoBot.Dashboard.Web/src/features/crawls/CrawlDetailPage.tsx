import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Link, useParams } from 'react-router-dom'
import { PageHeader } from '@/components/shared/PageHeader'
import { ErrorState, LoadingRows } from '@/components/shared/States'
import { Button } from '@/components/ui/button'
import { errorMessage } from '@/lib/api'
import { formatDate } from '@/lib/format'
import type { Crawl } from '@/types/api'
import { CrawlContent } from './CrawlContent'
import { CrawlStatusBadge } from './CrawlStatusBadge'
import { scopeWord } from './crawl-format'
import { cancelCrawl, crawlKey, crawlsKey } from './crawls-api'
import { ExcludedCard, ProgressCards } from './ProgressCards'
import { useCrawl } from './useCrawls'

function CancelButton({ crawl }: { crawl: Crawl }) {
  const client = useQueryClient()
  const cancel = useMutation({
    mutationFn: () => cancelCrawl(crawl.id),
    onSuccess: (updated) => {
      client.setQueryData(crawlKey(crawl.id), updated)
      void client.invalidateQueries({ queryKey: crawlsKey })
    },
  })
  if (crawl.done) {
    return null
  }
  return (
    <Button variant="outline" onClick={() => cancel.mutate()} disabled={cancel.isPending} title={cancel.isError ? errorMessage(cancel.error) : undefined}>
      Cancel crawl
    </Button>
  )
}

function CrawlFacts({ crawl }: { crawl: Crawl }) {
  return (
    <div className="flex flex-wrap items-center gap-3 text-[13px] text-muted-foreground">
      <CrawlStatusBadge status={crawl.status} />
      <span>{scopeWord(crawl.scope)}</span>
      <span>Started {formatDate(crawl.createdAt)}</span>
      {crawl.completedAt ? <span>Finished {formatDate(crawl.completedAt)}</span> : null}
      <span>Kept until {formatDate(crawl.expiresAt)}</span>
    </div>
  )
}

function CrawlView({ crawl }: { crawl: Crawl }) {
  return (
    <>
      <PageHeader kicker="Crawl" title={crawl.url} actions={<CancelButton crawl={crawl} />} />
      <CrawlFacts crawl={crawl} />
      {crawl.error ? (
        <p role="alert" className="m-0 text-[13px] text-signal-ink">
          {crawl.error}
        </p>
      ) : null}
      <ProgressCards crawl={crawl} />
      <ExcludedCard excludedBy={crawl.progress.excludedBy} />
      <h2 className="m-0 text-xl font-semibold">Content</h2>
      <CrawlContent crawl={crawl} />
    </>
  )
}

export function CrawlDetailPage() {
  const { crawlId = '' } = useParams()
  const query = useCrawl(crawlId)
  if (query.isError) {
    return (
      <>
        <Link to="/" className="text-[13px] hover:underline">
          Back to crawls
        </Link>
        <ErrorState error={query.error} onRetry={() => void query.refetch()} />
      </>
    )
  }
  return query.data ? <CrawlView crawl={query.data} /> : <LoadingRows rows={8} />
}
