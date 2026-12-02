import { useMutation, useQueryClient } from '@tanstack/react-query'
import { useState, type FormEvent } from 'react'
import { useNavigate } from 'react-router-dom'
import { Button } from '@/components/ui/button'
import { DialogFooter } from '@/components/ui/dialog'
import type { CrawlLimits, CrawlModeInfo } from '@/types/api'
import { NumberField, ToggleField, UrlField } from './ModeFields'
import { createCrawl, crawlKeys } from './crawl-api'
import {
  buildCrawlRequest,
  canOverride,
  depthHint,
  hasErrors,
  hasNumberFields,
  initialForm,
  limitHint,
  settingsNote,
  validateForm,
  type CrawlForm,
  type FormErrors,
} from './crawl-modes'
import { NO_PROBLEMS, mergeErrors, serverProblems } from './crawl-problems'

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

type ExtraProps = {
  mode: CrawlModeInfo
  limits: CrawlLimits
  form: CrawlForm
  errors: FormErrors
  disabled: boolean
  onChange: (patch: Partial<CrawlForm>) => void
}

function NumberFields({ mode, limits, form, errors, disabled, onChange }: ExtraProps) {
  return (
    <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
      {canOverride(mode, 'linkLimit') ? (
        <NumberField id="crawl-limit" label="Link limit" hint={limitHint(mode, limits)} value={form.linkLimit} error={errors.linkLimit} disabled={disabled} onChange={(linkLimit) => onChange({ linkLimit })} />
      ) : null}
      {canOverride(mode, 'maxDepth') ? (
        <NumberField id="crawl-depth" label="Depth" hint={depthHint(mode, limits)} value={form.maxDepth} error={errors.maxDepth} disabled={disabled} onChange={(maxDepth) => onChange({ maxDepth })} />
      ) : null}
    </div>
  )
}

function ModeExtras(props: ExtraProps) {
  const { mode, limits, form, disabled, onChange } = props
  const note = settingsNote(mode, limits)
  return (
    <>
      {note ? <p className="m-0 text-[13px] text-muted-foreground">{note}</p> : null}
      {hasNumberFields(mode) ? <NumberFields {...props} /> : null}
      {canOverride(mode, 'followExternalLinks') ? (
        <ToggleField id="crawl-external" label="Follow links to other sites" checked={form.followExternalLinks} disabled={disabled} onChange={(followExternalLinks) => onChange({ followExternalLinks })} />
      ) : null}
    </>
  )
}

type Props = { mode: CrawlModeInfo; limits: CrawlLimits; url: string; onBack: (url: string) => void; onDone: () => void }

export function ModeSettingsForm({ mode, limits, url, onBack, onDone }: Props) {
  const [form, setForm] = useState<CrawlForm>(() => initialForm(mode, url))
  const [submitted, setSubmitted] = useState(false)
  const start = useStartCrawl(onDone)
  const errors = validateForm(mode, form, limits)
  const server = start.isError ? serverProblems(start.error) : NO_PROBLEMS
  const shown = submitted ? mergeErrors(errors, server.fields) : { ...errors, url: null }
  const change = (patch: Partial<CrawlForm>) => {
    start.reset()
    setForm({ ...form, ...patch })
  }

  const submit = (event: FormEvent) => {
    event.preventDefault()
    setSubmitted(true)
    if (!hasErrors(errors)) {
      start.mutate(buildCrawlRequest(mode, form))
    }
  }

  return (
    <form noValidate onSubmit={submit} className="flex flex-col gap-5">
      <UrlField id="crawl-url" label="URL" hint="Include https://." value={form.url} error={shown.url} disabled={start.isPending} onChange={(url) => change({ url })} />
      <ModeExtras mode={mode} limits={limits} form={form} errors={shown} disabled={start.isPending} onChange={change} />
      <ToggleField id="crawl-js" label="Render JavaScript in a browser (slower)" checked={form.useJsRendering} disabled={start.isPending} onChange={(useJsRendering) => change({ useJsRendering })} />
      {server.rest ? (
        <p role="alert" className="m-0 rounded-md bg-signal-100 p-3 text-[13px] leading-[18px] text-signal-ink">
          <strong>The crawl was not started.</strong> {server.rest}
        </p>
      ) : null}
      <DialogFooter className="gap-2 sm:gap-0">
        <Button type="button" variant="ghost" onClick={() => onBack(form.url)} disabled={start.isPending}>
          Back
        </Button>
        <Button type="submit" disabled={start.isPending}>
          {start.isPending ? 'Starting…' : 'Start crawl'}
        </Button>
      </DialogFooter>
    </form>
  )
}
