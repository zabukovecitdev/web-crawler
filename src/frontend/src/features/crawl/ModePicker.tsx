import { useRef, useState, type KeyboardEvent } from 'react'
import type { CrawlModeInfo } from '@/types/api'
import { modeIcon, nextModeIndex } from './crawl-modes'

type Props = { modes: CrawlModeInfo[]; selected?: string | null; onPick: (mode: CrawlModeInfo) => void }

export function ModePicker({ modes, selected, onPick }: Props) {
  const [active, setActive] = useState(() => Math.max(0, modes.findIndex((mode) => mode.name === selected)))
  const buttons = useRef<(HTMLButtonElement | null)[]>([])

  const onKeyDown = (event: KeyboardEvent, index: number) => {
    const next = nextModeIndex(event.key, index, modes.length)
    if (next === null) {
      return
    }
    event.preventDefault()
    setActive(next)
    buttons.current[next]?.focus()
  }

  return (
    <div role="group" aria-label="Crawl mode" className="grid grid-cols-1 gap-3 sm:grid-cols-3">
      {modes.map((mode, index) => {
        const Icon = modeIcon(mode.name)
        return (
          <button
            key={mode.name}
            ref={(element) => {
              buttons.current[index] = element
            }}
            type="button"
            tabIndex={index === active ? 0 : -1}
            onClick={() => onPick(mode)}
            onKeyDown={(event) => onKeyDown(event, index)}
            className="flex flex-col items-start gap-2 rounded-md border bg-card p-4 text-left transition-colors hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 sm:aspect-square"
          >
            <Icon aria-hidden className="h-6 w-6" />
            <span className="text-base font-semibold">{mode.title}</span>
            <span className="text-[13px] leading-[18px] text-muted-foreground">{mode.line}</span>
          </button>
        )
      })}
    </div>
  )
}
