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
  last: CrawlMode | null
  url: string
  onPick: (name: CrawlMode) => void
  onBack: (url: string) => void
  onDone: () => void
}

function FlowBody({ query, mode, last, url, onPick, onBack, onDone }: BodyProps) {
  if (query.isError) {
    return <ErrorState error={query.error} onRetry={() => void query.refetch()} />
  }
  if (!query.data) {
    return <LoadingRows rows={3} />
  }
  if (mode) {
    return <ModeSettingsForm mode={mode} limits={query.data.limits} url={url} onBack={onBack} onDone={onDone} />
  }
  return <ModePicker modes={query.data.modes} selected={last} onPick={(picked) => onPick(picked.name)} />
}

type FlowProps = { initialUrl?: string; initialMode?: CrawlMode; onDone: () => void }

function useFlowState(initialUrl: string | undefined, initialMode: CrawlMode | undefined) {
  const [last, setLast] = useState<CrawlMode | null>(initialMode ?? null)
  const [inForm, setInForm] = useState(initialMode !== undefined)
  const [url, setUrl] = useState(initialUrl ?? '')
  const onPick = (name: CrawlMode) => {
    setLast(name)
    setInForm(true)
  }
  const onBack = (typed: string) => {
    setUrl(typed)
    setInForm(false)
  }
  return { last, inForm, url, onPick, onBack }
}

function NewCrawlFlow({ initialUrl, initialMode, onDone }: FlowProps) {
  const query = useCrawlModes()
  const { last, inForm, url, onPick, onBack } = useFlowState(initialUrl, initialMode)
  const mode = inForm ? query.data?.modes.find((item) => item.name === last) : undefined
  return (
    <>
      <DialogHeader className="gap-2 text-left">
        <p className="label">New crawl</p>
        <DialogTitle className="text-[22px] leading-7 tracking-[-0.01em]">{mode?.title ?? 'Choose a crawl mode'}</DialogTitle>
        <DialogDescription>{mode?.line ?? 'SamoBot always follows the robots.txt of each site.'}</DialogDescription>
      </DialogHeader>
      <FlowBody query={query} mode={mode} last={last} url={url} onPick={onPick} onBack={onBack} onDone={onDone} />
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
