import type { UseQueryResult } from '@tanstack/react-query'
import { useState } from 'react'
import { ErrorState, LoadingRows } from '@/components/shared/States'
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import type { CrawlMode, CrawlModeInfo, CrawlModes } from '@/types/api'
import { ModePicker } from './ModePicker'
import { ModeSettingsForm } from './ModeSettingsForm'
import { useCrawlModes } from './useCrawlModes'

export type NewCrawlDialogProps = {
  open: boolean
  onOpenChange: (open: boolean) => void
  initialUrl?: string
  initialMode?: CrawlMode
}

type BodyProps = {
  query: UseQueryResult<CrawlModes>
  mode: CrawlModeInfo | undefined
  initialUrl?: string
  onPick: (name: CrawlMode) => void
  onBack: () => void
  onDone: () => void
}

function FlowBody({ query, mode, initialUrl, onPick, onBack, onDone }: BodyProps) {
  if (query.isError) {
    return <ErrorState error={query.error} onRetry={() => void query.refetch()} />
  }
  if (!query.data) {
    return <LoadingRows rows={3} />
  }
  if (mode) {
    return <ModeSettingsForm mode={mode} limits={query.data.limits} initialUrl={initialUrl} onBack={onBack} onDone={onDone} />
  }
  return <ModePicker modes={query.data.modes} onPick={(picked) => onPick(picked.name)} />
}

type FlowProps = { initialUrl?: string; initialMode?: CrawlMode; onDone: () => void }

function NewCrawlFlow({ initialUrl, initialMode, onDone }: FlowProps) {
  const query = useCrawlModes()
  const [picked, setPicked] = useState<CrawlMode | null>(initialMode ?? null)
  const mode = query.data?.modes.find((item) => item.name === picked)
  return (
    <>
      <DialogHeader className="gap-2 text-left">
        <p className="label">New crawl</p>
        <DialogTitle className="text-[22px] leading-7 tracking-[-0.01em]">{mode?.title ?? 'Choose a crawl mode'}</DialogTitle>
        <DialogDescription>{mode?.line ?? 'SamoBot always follows the robots.txt of each site.'}</DialogDescription>
      </DialogHeader>
      <FlowBody query={query} mode={mode} initialUrl={initialUrl} onPick={setPicked} onBack={() => setPicked(null)} onDone={onDone} />
    </>
  )
}

export function NewCrawlDialog({ open, onOpenChange, initialUrl, initialMode }: NewCrawlDialogProps) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[92vh] max-w-2xl overflow-y-auto">
        <NewCrawlFlow initialUrl={initialUrl} initialMode={initialMode} onDone={() => onOpenChange(false)} />
      </DialogContent>
    </Dialog>
  )
}
