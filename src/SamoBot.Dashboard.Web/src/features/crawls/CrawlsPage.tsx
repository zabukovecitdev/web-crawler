import { Plus } from 'lucide-react'
import { useState } from 'react'
import { PageHeader } from '@/components/shared/PageHeader'
import { EmptyState, ErrorState, LoadingRows } from '@/components/shared/States'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import { CrawlsTable } from './CrawlsTable'
import { NewCrawlDialog } from './NewCrawlDialog'
import { useCrawlList } from './useCrawls'

function CrawlsBody() {
  const query = useCrawlList()
  if (query.isError) {
    return <ErrorState error={query.error} onRetry={() => void query.refetch()} />
  }
  if (!query.data) {
    return <LoadingRows rows={6} />
  }
  const crawls = query.data.pages.flatMap((page) => page.items)
  if (crawls.length === 0) {
    return <EmptyState title="No crawls yet">Start one with New crawl. Crawls started over the API or MCP show up here too.</EmptyState>
  }
  return (
    <>
      <CrawlsTable crawls={crawls} />
      {query.hasNextPage ? (
        <div className="p-4">
          <Button variant="outline" onClick={() => void query.fetchNextPage()} disabled={query.isFetchingNextPage}>
            Load more
          </Button>
        </div>
      ) : null}
    </>
  )
}

export function CrawlsPage() {
  const [open, setOpen] = useState(false)
  return (
    <>
      <PageHeader
        kicker="Crawls"
        title="Clean content for agents"
        actions={
          <Button onClick={() => setOpen(true)}>
            <Plus strokeWidth={1.5} />
            New crawl
          </Button>
        }
      />
      <Card className="shadow-zb-1">
        <CrawlsBody />
      </Card>
      <NewCrawlDialog open={open} onOpenChange={setOpen} />
    </>
  )
}
