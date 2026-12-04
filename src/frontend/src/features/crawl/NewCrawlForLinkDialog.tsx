import type { JobLinkDto } from '@/types/api'
import { NewCrawlDialog } from './NewCrawlDialog'

type Props = { link: JobLinkDto | null; onClose: () => void }

export function NewCrawlForLinkDialog({ link, onClose }: Props) {
  return (
    <NewCrawlDialog open={link !== null} onOpenChange={(open) => (open ? undefined : onClose())} initialUrl={link?.url} initialMode="page" />
  )
}
