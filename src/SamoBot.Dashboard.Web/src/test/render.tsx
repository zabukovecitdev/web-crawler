import { render } from '@testing-library/react'
import type { ReactElement } from 'react'
import { vi } from 'vitest'
import { Providers } from './Providers'

export function renderWithProviders(ui: ReactElement) {
  return render(ui, { wrapper: Providers })
}

export type Route = (request: Request) => Response | Promise<Response>

export function stubApi(routes: Record<string, Route>) {
  const fetchMock = vi.fn((input: string | URL | Request, init?: RequestInit) => {
    const request = new Request(input, init)
    const path = new URL(request.url).pathname
    const route = routes[`${request.method} ${path}`]
    return Promise.resolve(route ? route(request) : new Response('missing', { status: 404 }))
  })
  vi.stubGlobal('fetch', fetchMock)
  return fetchMock
}
