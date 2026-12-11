import { EmptyState, ErrorState, LoadingRows } from '@/components/shared/States'
import { Button } from '@/components/ui/button'
import type { Crawl } from '@/types/api'
import { PageCard } from './PageCard'
import { useCrawlContent } from './useCrawls'

export function CrawlContent({ crawl }: { crawl: Crawl }) {
  const query = useCrawlContent(crawl.id, !crawl.done)
  if (query.isError) {
    return <ErrorState error={query.error} onRetry={() => void query.refetch()} />
  }
  if (!query.data) {
    return <LoadingRows rows={4} />
  }
  const pages = query.data.pages.flatMap((page) => page.items)
  if (pages.length === 0) {
    return <EmptyState title={crawl.done ? 'No content' : 'No pages yet'}>{crawl.done ? crawl.error : 'Pages appear here as soon as they are crawled.'}</EmptyState>
  }
  return (
    <div className="flex flex-col gap-4">
      {pages.map((page) => (
        <PageCard key={page.url} page={page} />
      ))}
      {query.hasNextPage ? (
        <Button variant="outline" className="self-start" onClick={() => void query.fetchNextPage()} disabled={query.isFetchingNextPage}>
          Load more
        </Button>
      ) : null}
    </div>
  )
}
