import { ApiError, errorMessage } from '@/lib/api'
import type { FormErrors } from './crawl-modes'

export type ServerProblems = { fields: FormErrors; rest: string | null }

export const NO_PROBLEMS: ServerProblems = { fields: { url: null, linkLimit: null, maxDepth: null }, rest: null }

const FIELDS = ['url', 'linkLimit', 'maxDepth']

function errorsOf(error: unknown): Record<string, string[]> | null {
  if (!(error instanceof ApiError)) {
    return null
  }
  try {
    const body = JSON.parse(error.body) as { errors?: unknown }
    return typeof body.errors === 'object' && body.errors !== null ? (body.errors as Record<string, string[]>) : null
  } catch {
    return null
  }
}

export function serverProblems(error: unknown): ServerProblems {
  const errors = errorsOf(error)
  if (!errors) {
    return { fields: NO_PROBLEMS.fields, rest: errorMessage(error) }
  }
  const text = (name: string): string | null => errors[name]?.join(' ') ?? null
  const rest = Object.entries(errors)
    .filter(([name]) => !FIELDS.includes(name))
    .flatMap(([, messages]) => messages)
    .join(' ')
  return { fields: { url: text('url'), linkLimit: text('linkLimit'), maxDepth: text('maxDepth') }, rest: rest || null }
}

export function mergeErrors(client: FormErrors, server: FormErrors): FormErrors {
  return { url: server.url ?? client.url, linkLimit: server.linkLimit ?? client.linkLimit, maxDepth: server.maxDepth ?? client.maxDepth }
}
