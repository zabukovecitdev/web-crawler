import { useMutation, useQueryClient } from '@tanstack/react-query'
import { useState, type FormEvent } from 'react'
import { useNavigate } from 'react-router-dom'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { errorMessage } from '@/lib/api'
import type { CrawlScope } from '@/types/api'
import { newConversationId, scopeWord, toRequest, type CrawlForm } from './crawl-format'
import { crawlsKey, startCrawl } from './crawls-api'

export type NewCrawlDialogProps = { open: boolean; onOpenChange: (open: boolean) => void }

const EMPTY: CrawlForm = { url: '', scope: 'page', maxPages: '', maxDepth: '' }

const SCOPES: CrawlScope[] = ['page', 'site']

function ScopePicker({ value, onChange }: { value: CrawlScope; onChange: (scope: CrawlScope) => void }) {
  return (
    <div className="flex gap-2" role="radiogroup" aria-label="Scope">
      {SCOPES.map((scope) => (
        <Button
          key={scope}
          type="button"
          role="radio"
          aria-checked={value === scope}
          variant={value === scope ? 'default' : 'outline'}
          onClick={() => onChange(scope)}
        >
          {scopeWord(scope)}
        </Button>
      ))}
    </div>
  )
}

type NumberFieldProps = { id: string; label: string; placeholder: string; value: string; onChange: (value: string) => void }

function NumberField({ id, label, placeholder, value, onChange }: NumberFieldProps) {
  return (
    <div className="flex flex-1 flex-col gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      <Input id={id} type="number" min={1} placeholder={placeholder} value={value} onChange={(e) => onChange(e.target.value)} />
    </div>
  )
}

function useStart(onDone: () => void) {
  const client = useQueryClient()
  const navigate = useNavigate()
  return useMutation({
    mutationFn: startCrawl,
    onSuccess: (crawl) => {
      void client.invalidateQueries({ queryKey: crawlsKey })
      onDone()
      navigate(`/crawls/${crawl.id}`)
    },
  })
}

function NewCrawlForm({ onDone }: { onDone: () => void }) {
  const [form, setForm] = useState<CrawlForm>(EMPTY)
  const start = useStart(onDone)
  const set = (patch: Partial<CrawlForm>) => setForm((current) => ({ ...current, ...patch }))
  const submit = (event: FormEvent) => {
    event.preventDefault()
    start.mutate(toRequest(form, newConversationId()))
  }
  return (
    <form className="flex flex-col gap-4" onSubmit={submit}>
      <div className="flex flex-col gap-1.5">
        <Label htmlFor="crawl-url">URL</Label>
        <Input id="crawl-url" type="url" required placeholder="https://example.com/docs" value={form.url} onChange={(e) => set({ url: e.target.value })} />
      </div>
      <ScopePicker value={form.scope} onChange={(scope) => set({ scope })} />
      {form.scope === 'site' ? (
        <div className="flex gap-3">
          <NumberField id="crawl-pages" label="Max pages" placeholder="100" value={form.maxPages} onChange={(maxPages) => set({ maxPages })} />
          <NumberField id="crawl-depth" label="Max depth" placeholder="5" value={form.maxDepth} onChange={(maxDepth) => set({ maxDepth })} />
        </div>
      ) : null}
      {start.isError ? (
        <p role="alert" className="m-0 text-[13px] text-signal-ink">
          {errorMessage(start.error)}
        </p>
      ) : null}
      <Button type="submit" disabled={start.isPending}>
        {start.isPending ? 'Starting…' : 'Start crawl'}
      </Button>
    </form>
  )
}

export function NewCrawlDialog({ open, onOpenChange }: NewCrawlDialogProps) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-lg">
        <DialogHeader className="gap-2 text-left">
          <p className="label">New crawl</p>
          <DialogTitle className="text-[22px] leading-7 tracking-[-0.01em]">Crawl a page or a site</DialogTitle>
          <DialogDescription>SamoBot follows robots.txt and paces every host. Each crawl gets its own conversation id.</DialogDescription>
        </DialogHeader>
        {open ? <NewCrawlForm onDone={() => onOpenChange(false)} /> : null}
      </DialogContent>
    </Dialog>
  )
}
