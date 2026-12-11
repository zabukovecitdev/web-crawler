import { HttpResponse } from 'msw'

export const MINUTE = 60_000

export function ago(ms: number): string {
  return new Date(Date.now() - ms).toISOString()
}

export function json<T>(body: T, status = 200, headers?: HeadersInit): Response {
  return HttpResponse.json(body as never, { status, headers })
}

export function notFound(): Response {
  return HttpResponse.json({ title: 'Not found', status: 404 }, { status: 404 })
}

export function noContent(): Response {
  return new HttpResponse(null, { status: 204 })
}
