import { Link } from 'react-router-dom'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { formatDate } from '@/lib/format'
import type { CrawlSummary } from '@/types/api'
import { CrawlStatusBadge } from './CrawlStatusBadge'
import { scopeWord } from './crawl-format'

function CrawlRow({ crawl }: { crawl: CrawlSummary }) {
  return (
    <TableRow>
      <TableCell className="max-w-[420px] truncate">
        <Link to={`/crawls/${crawl.id}`} className="font-medium hover:underline">
          {crawl.url}
        </Link>
      </TableCell>
      <TableCell>{scopeWord(crawl.scope)}</TableCell>
      <TableCell>
        <CrawlStatusBadge status={crawl.status} />
      </TableCell>
      <TableCell className="readout whitespace-nowrap">{formatDate(crawl.createdAt)}</TableCell>
    </TableRow>
  )
}

export function CrawlsTable({ crawls }: { crawls: CrawlSummary[] }) {
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>URL</TableHead>
          <TableHead>Scope</TableHead>
          <TableHead>Status</TableHead>
          <TableHead>Started</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {crawls.map((crawl) => (
          <CrawlRow key={crawl.id} crawl={crawl} />
        ))}
      </TableBody>
    </Table>
  )
}
