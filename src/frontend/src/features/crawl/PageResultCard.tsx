import { useMutation } from '@tanstack/react-query'
import { toast } from 'sonner'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import type { CrawlResult } from '@/types/api'
import { MarkdownView } from '../sites/MarkdownView'
import { Panel } from '../sites/Panel'
import { downloadMarkdown } from './crawl-download'
import { errorMessage } from './crawl-api'

function IndexedBadge({ result }: { result: CrawlResult }) {
  if (result.indexed) {
    return <Badge variant="success">Indexed</Badge>
  }
  return <Badge variant="warning">Not indexed{result.notIndexedReason ? `: ${result.notIndexedReason}` : ''}</Badge>
}

export function PageResultCard({ result }: { result: CrawlResult }) {
  const download = useMutation({
    mutationFn: () => downloadMarkdown(result),
    onError: (error) => toast.error(errorMessage(error)),
  })
  return (
    <Panel title={result.title ?? result.finalUrl} kicker="Result">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex min-w-0 flex-col gap-2">
          <p className="readout m-0 text-[13px] [overflow-wrap:anywhere]">{result.finalUrl}</p>
          <div className="flex flex-wrap items-center gap-2">
            {result.statusCode === null ? null : <Badge variant="neutral">HTTP {result.statusCode}</Badge>}
            <IndexedBadge result={result} />
          </div>
        </div>
        <Button variant="outline" size="sm" disabled={download.isPending} onClick={() => download.mutate()}>
          Download .md
        </Button>
      </div>
      <MarkdownView id={result.pageId} mode="rendered" />
    </Panel>
  )
}
