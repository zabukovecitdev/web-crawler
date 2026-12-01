import { useRef, useState, type KeyboardEvent } from 'react'
import type { CrawlMode } from '@/types/api'
import { CRAWL_MODES, nextModeIndex } from './crawl-modes'

export function ModePicker({ onPick }: { onPick: (mode: CrawlMode) => void }) {
  const [active, setActive] = useState(0)
  const buttons = useRef<(HTMLButtonElement | null)[]>([])

  const onKeyDown = (event: KeyboardEvent, index: number) => {
    const next = nextModeIndex(event.key, index, CRAWL_MODES.length)
    if (next === null) {
      return
    }
    event.preventDefault()
    setActive(next)
    buttons.current[next]?.focus()
  }

  return (
    <div role="radiogroup" aria-label="Crawl mode" className="grid grid-cols-1 gap-3 sm:grid-cols-3">
      {CRAWL_MODES.map(({ mode, icon: Icon, title, line }, index) => (
        <button
          key={mode}
          ref={(element) => {
            buttons.current[index] = element
          }}
          type="button"
          role="radio"
          aria-checked={false}
          tabIndex={index === active ? 0 : -1}
          onClick={() => onPick(mode)}
          onKeyDown={(event) => onKeyDown(event, index)}
          className="flex flex-col items-start gap-2 rounded-md border bg-card p-4 text-left transition-colors hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 sm:aspect-square"
        >
          <Icon aria-hidden className="h-6 w-6" />
          <span className="text-base font-semibold">{title}</span>
          <span className="text-[13px] leading-[18px] text-muted-foreground">{line}</span>
        </button>
      ))}
    </div>
  )
}
