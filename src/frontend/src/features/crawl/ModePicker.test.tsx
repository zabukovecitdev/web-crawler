import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'
import { CRAWL_MODES } from '@/mocks/data/crawlModes'
import { ModePicker } from './ModePicker'

const { modes } = CRAWL_MODES

describe('ModePicker', () => {
  it('renders one button per mode from the data, in a labelled group', () => {
    render(<ModePicker modes={modes} onPick={vi.fn()} />)
    const group = screen.getByRole('group', { name: 'Crawl mode' })
    const buttons = screen.getAllByRole('button')
    expect(buttons).toHaveLength(modes.length)
    expect(group.contains(buttons[0])).toBe(true)
    for (const mode of modes) {
      expect(screen.getByRole('button', { name: new RegExp(mode.title) }).textContent).toContain(mode.line)
    }
  })

  it('moves the focus and the tab stop with the arrow keys', async () => {
    const user = userEvent.setup()
    render(<ModePicker modes={modes} onPick={vi.fn()} />)
    const [first, second] = screen.getAllByRole('button')
    first.focus()
    await user.keyboard('{ArrowRight}')
    expect(document.activeElement).toBe(second)
    expect(second.getAttribute('tabindex')).toBe('0')
    expect(first.getAttribute('tabindex')).toBe('-1')
    await user.keyboard('{ArrowLeft}{ArrowLeft}')
    expect(document.activeElement).toBe(screen.getAllByRole('button')[modes.length - 1])
  })

  it('picks the mode with Enter and with a click', async () => {
    const user = userEvent.setup()
    const onPick = vi.fn()
    render(<ModePicker modes={modes} onPick={onPick} />)
    screen.getAllByRole('button')[1].focus()
    await user.keyboard('{Enter}')
    expect(onPick).toHaveBeenLastCalledWith(modes[1])
    await user.click(screen.getAllByRole('button')[2])
    expect(onPick).toHaveBeenLastCalledWith(modes[2])
  })

  it('starts the tab stop on the selected mode', () => {
    render(<ModePicker modes={modes} selected={modes[2].name} onPick={vi.fn()} />)
    expect(screen.getAllByRole('button')[2].getAttribute('tabindex')).toBe('0')
  })
})
