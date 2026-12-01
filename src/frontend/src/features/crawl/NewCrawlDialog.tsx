import { useState } from 'react'
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import type { CrawlMode } from '@/types/api'
import { ModePicker } from './ModePicker'
import { ModeSettingsForm } from './ModeSettingsForm'
import { modeInfo } from './crawl-modes'

export type NewCrawlDialogProps = {
  open: boolean
  onOpenChange: (open: boolean) => void
  initialUrl?: string
  initialMode?: CrawlMode
}

type FlowProps = { initialUrl?: string; initialMode?: CrawlMode; onDone: () => void }

function NewCrawlFlow({ initialUrl, initialMode, onDone }: FlowProps) {
  const [mode, setMode] = useState<CrawlMode | null>(initialMode ?? null)
  const info = mode ? modeInfo(mode) : undefined
  return (
    <>
      <DialogHeader className="gap-2 text-left">
        <p className="label">New crawl</p>
        <DialogTitle className="text-[22px] leading-7 tracking-[-0.01em]">{info?.title ?? 'Choose a crawl mode'}</DialogTitle>
        <DialogDescription>{info?.line ?? 'SamoBot always follows the robots.txt of each site.'}</DialogDescription>
      </DialogHeader>
      {mode ? (
        <ModeSettingsForm mode={mode} initialUrl={initialUrl} onBack={() => setMode(null)} onDone={onDone} />
      ) : (
        <ModePicker onPick={setMode} />
      )}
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
