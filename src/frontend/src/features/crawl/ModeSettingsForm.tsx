import { useMutation, useQueryClient } from '@tanstack/react-query'
import { useState, type FormEvent } from 'react'
import { useNavigate } from 'react-router-dom'
import { Button } from '@/components/ui/button'
import { DialogFooter } from '@/components/ui/dialog'
import { formatNumber } from '@/lib/format'
import type { CrawlMode } from '@/types/api'
import { NumberField, RenderingToggle, UrlField } from './ModeFields'
import { createCrawl, crawlKeys, errorMessage } from './crawl-api'
import { buildCrawlRequest, DEFAULT_SETTINGS, DEPTH, hasErrors, LINK_LIMIT, modeInfo, SITE_PAGE_CAP, validateSettings, type CrawlSettings, type SettingsErrors } from './crawl-modes'

function useStartCrawl(onDone: () => void) {
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: createCrawl,
    onSuccess: (started) => {
      void queryClient.invalidateQueries({ queryKey: crawlKeys.jobs })
      onDone()
      navigate(`/crawls/${started.jobId}`)
    },
  })
}

type ExtraProps = { mode: CrawlMode; settings: CrawlSettings; errors: SettingsErrors; disabled: boolean; onChange: (patch: Partial<CrawlSettings>) => void }

function ModeExtras({ mode, settings, errors, disabled, onChange }: ExtraProps) {
  if (mode === 'site') {
    return <p className="m-0 text-[13px] text-muted-foreground">Stays on this host. Stops at {formatNumber(SITE_PAGE_CAP)} pages.</p>
  }
  if (mode === 'page') {
    return null
  }
  return (
    <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
      <NumberField id="crawl-limit" label="Link limit" hint={`Stops after this many links, ${formatNumber(LINK_LIMIT.min)} to ${formatNumber(LINK_LIMIT.max)}.`} value={settings.linkLimit} error={errors.linkLimit} disabled={disabled} onChange={(linkLimit) => onChange({ linkLimit })} />
      <NumberField id="crawl-depth" label="Depth" hint={`Links away from the first page, ${DEPTH.min} to ${DEPTH.max}.`} value={settings.maxDepth} error={errors.maxDepth} disabled={disabled} onChange={(maxDepth) => onChange({ maxDepth })} />
    </div>
  )
}

type Props = { mode: CrawlMode; initialUrl?: string; onBack: () => void; onDone: () => void }

export function ModeSettingsForm({ mode, initialUrl, onBack, onDone }: Props) {
  const [settings, setSettings] = useState<CrawlSettings>({ ...DEFAULT_SETTINGS, url: initialUrl ?? '' })
  const [submitted, setSubmitted] = useState(false)
  const start = useStartCrawl(onDone)
  const errors = validateSettings(mode, settings)
  const shown = submitted ? errors : { url: null, linkLimit: errors.linkLimit, maxDepth: errors.maxDepth }

  const submit = (event: FormEvent) => {
    event.preventDefault()
    setSubmitted(true)
    if (!hasErrors(errors)) {
      start.mutate(buildCrawlRequest(mode, settings))
    }
  }

  return (
    <form noValidate onSubmit={submit} className="flex flex-col gap-5">
      <UrlField id="crawl-url" label="URL" hint="Include https://." value={settings.url} error={shown.url} disabled={start.isPending} onChange={(url) => setSettings({ ...settings, url })} />
      <ModeExtras mode={mode} settings={settings} errors={shown} disabled={start.isPending} onChange={(patch) => setSettings({ ...settings, ...patch })} />
      <RenderingToggle checked={settings.useJsRendering} disabled={start.isPending} onChange={(useJsRendering) => setSettings({ ...settings, useJsRendering })} />
      {start.isError ? (
        <p role="alert" className="m-0 rounded-md bg-signal-100 p-3 text-[13px] leading-[18px] text-signal-ink">
          <strong>The crawl was not started.</strong> {errorMessage(start.error)}
        </p>
      ) : null}
      <DialogFooter className="gap-2 sm:gap-0">
        <Button type="button" variant="ghost" onClick={onBack} disabled={start.isPending}>
          Back
        </Button>
        <Button type="submit" disabled={start.isPending}>
          {start.isPending ? 'Starting…' : modeInfo(mode)?.submit}
        </Button>
      </DialogFooter>
    </form>
  )
}
