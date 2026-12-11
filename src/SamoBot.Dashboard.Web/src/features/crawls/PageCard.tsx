import { useState } from 'react'
import { StatusBadge } from '@/components/shared/StatusBadge'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import { MarkdownRender } from '@/features/content/MarkdownRender'
import type { CrawledPage } from '@/types/api'

function PageMeta({ page }: { page: CrawledPage }) {
  return (
    <div className="flex min-w-0 flex-col gap-1">
      <p className="m-0 truncate text-[15px] font-semibold">{page.title || page.url}</p>
      <a href={page.url} target="_blank" rel="noopener noreferrer nofollow" className="truncate text-[13px] text-muted-foreground hover:underline">
        {page.url}
      </a>
      {page.description ? <p className="m-0 text-[13px] text-muted-foreground">{page.description}</p> : null}
    </div>
  )
}

export function PageCard({ page }: { page: CrawledPage }) {
  const [view, setView] = useState<'closed' | 'rendered' | 'markdown'>('closed')
  return (
    <Card className="flex flex-col gap-3 p-5 shadow-zb-1">
      <div className="flex items-start justify-between gap-3">
        <PageMeta page={page} />
        <StatusBadge code={page.statusCode} />
      </div>
      <div className="flex flex-wrap items-center gap-2">
        <Button size="sm" variant={view === 'rendered' ? 'default' : 'outline'} onClick={() => setView(view === 'rendered' ? 'closed' : 'rendered')}>
          Rendered
        </Button>
        <Button size="sm" variant={view === 'markdown' ? 'default' : 'outline'} onClick={() => setView(view === 'markdown' ? 'closed' : 'markdown')}>
          Markdown
        </Button>
        {page.truncated ? <span className="text-[13px] text-muted-foreground">Cut to the size limit</span> : null}
      </div>
      {view === 'rendered' ? <MarkdownRender markdown={page.markdown} /> : null}
      {view === 'markdown' ? (
        <pre className="m-0 max-h-[60vh] overflow-auto whitespace-pre-wrap rounded-md bg-muted p-4 font-mono text-[12px]">{page.markdown}</pre>
      ) : null}
    </Card>
  )
}
