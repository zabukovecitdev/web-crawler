import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { CRAWL_MODES } from '@/mocks/data/crawlModes'
import { renderWithProviders, stubApi, type Route } from '@/test/render'
import { NewCrawlDialog } from './NewCrawlDialog'

const STARTED = { token: 't', jobId: 7, mode: 'spider', status: 'running', statusUrl: '/api/v1/crawls/t' }
const accepted: Route = () => Response.json(STARTED, { status: 202 })

function openDialog(create: Route = accepted) {
  const fetchMock = stubApi({ 'GET /api/v1/crawl-modes': () => Response.json(CRAWL_MODES), 'POST /api/v1/crawls': create })
  renderWithProviders(<NewCrawlDialog open onOpenChange={vi.fn()} />)
  return fetchMock
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('NewCrawlDialog', () => {
  it('focuses the URL field after a mode is picked', async () => {
    const user = userEvent.setup()
    openDialog()
    await user.click(await screen.findByRole('button', { name: /Spider/ }))
    expect(document.activeElement).toBe(screen.getByLabelText('URL'))
  })

  it('keeps the typed URL and the active card when going back', async () => {
    const user = userEvent.setup()
    openDialog()
    await user.click(await screen.findByRole('button', { name: /Spider/ }))
    await user.type(screen.getByLabelText('URL'), 'https://example.com')
    await user.click(screen.getByRole('button', { name: 'Back' }))
    expect(screen.getByRole('button', { name: /Spider/ }).getAttribute('tabindex')).toBe('0')
    await user.click(screen.getByRole('button', { name: /Whole site/ }))
    expect((screen.getByLabelText('URL') as HTMLInputElement).value).toBe('https://example.com')
  })

  it('sends only the fields the user changed', async () => {
    const user = userEvent.setup()
    const fetchMock = openDialog()
    await user.click(await screen.findByRole('button', { name: /Spider/ }))
    await user.type(screen.getByLabelText('URL'), 'https://example.com')
    await user.clear(screen.getByLabelText('Link limit'))
    await user.type(screen.getByLabelText('Link limit'), '200')
    await user.click(screen.getByRole('button', { name: 'Start crawl' }))
    await waitFor(() => expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'POST')).toBe(true))
    const post = fetchMock.mock.calls.find(([, init]) => init?.method === 'POST')
    expect(JSON.parse(String(post?.[1]?.body))).toEqual({ mode: 'spider', url: 'https://example.com', useJsRendering: false, linkLimit: 200 })
  })

  it('shows the field errors of a 400 on the fields', async () => {
    const user = userEvent.setup()
    const errors = { url: ['Seed URL 1: only http and https URLs are allowed.'], linkLimit: ['The linkLimit must be between 1 and 10000.'] }
    openDialog(() => Response.json({ title: 'One or more validation errors occurred.', status: 400, errors }, { status: 400 }))
    await user.click(await screen.findByRole('button', { name: /Spider/ }))
    await user.type(screen.getByLabelText('URL'), 'https://example.com')
    await user.click(screen.getByRole('button', { name: 'Start crawl' }))
    expect((await screen.findByText(errors.url[0])).getAttribute('id')).toBe('crawl-url-hint')
    expect(screen.getByText(errors.linkLimit[0]).getAttribute('id')).toBe('crawl-limit-hint')
    expect(screen.queryByRole('alert')).toBeNull()
  })
})
