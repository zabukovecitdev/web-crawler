import { FileText, Map, Network, type LucideIcon } from 'lucide-react'
import { formatNumber } from '@/lib/format'
import type { CrawlMode, CreateCrawlRequest } from '@/types/api'

export type ModeInfo = { mode: CrawlMode; icon: LucideIcon; title: string; line: string; submit: string }

export const CRAWL_MODES: ModeInfo[] = [
  { mode: 'page', icon: FileText, title: 'Single page', line: 'Fetch one page and get it as Markdown.', submit: 'Get page' },
  { mode: 'site', icon: Map, title: 'Whole site', line: 'Index every page of one site, starting from its sitemap.', submit: 'Index site' },
  { mode: 'spider', icon: Network, title: 'Spider', line: 'Follow links outward, up to a limit.', submit: 'Start spider' },
]

export function modeInfo(mode: string): ModeInfo | undefined {
  return CRAWL_MODES.find((info) => info.mode === mode)
}

export function modeLabel(mode: string): string {
  return modeInfo(mode)?.title ?? mode.charAt(0).toUpperCase() + mode.slice(1)
}

export const LINK_LIMIT = { min: 1, max: 10_000 }
export const DEPTH = { min: 1, max: 10 }

export type CrawlSettings = { url: string; useJsRendering: boolean; linkLimit: string; maxDepth: string }
export type SettingsErrors = { url: string | null; linkLimit: string | null; maxDepth: string | null }

export const DEFAULT_SETTINGS: CrawlSettings = { url: '', useJsRendering: false, linkLimit: '500', maxDepth: '3' }

export function validateUrl(value: string): string | null {
  const text = value.trim()
  if (!text) {
    return 'Enter the address of the site.'
  }
  try {
    const url = new URL(text)
    return url.protocol === 'http:' || url.protocol === 'https:' ? null : 'Use an address that starts with http:// or https://.'
  } catch {
    return 'This is not a full web address. Include https://.'
  }
}

function validateRange(value: string, label: string, range: { min: number; max: number }): string | null {
  const number = Number(value)
  const valid = value.trim() !== '' && Number.isInteger(number) && number >= range.min && number <= range.max
  return valid ? null : `${label} must be a whole number from ${formatNumber(range.min)} to ${formatNumber(range.max)}.`
}

export function validateSettings(mode: CrawlMode, settings: CrawlSettings): SettingsErrors {
  const spider = mode === 'spider'
  return {
    url: validateUrl(settings.url),
    linkLimit: spider ? validateRange(settings.linkLimit, 'Link limit', LINK_LIMIT) : null,
    maxDepth: spider ? validateRange(settings.maxDepth, 'Depth', DEPTH) : null,
  }
}

export function hasErrors(errors: SettingsErrors): boolean {
  return Object.values(errors).some((error) => error !== null)
}

export function buildCrawlRequest(mode: CrawlMode, settings: CrawlSettings): CreateCrawlRequest {
  const request: CreateCrawlRequest = { mode, url: settings.url.trim(), useJsRendering: settings.useJsRendering }
  return mode === 'spider' ? { ...request, linkLimit: Number(settings.linkLimit), maxDepth: Number(settings.maxDepth) } : request
}

const ARROW_STEP: Record<string, number> = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }

export function nextModeIndex(key: string, index: number, count: number): number | null {
  const step = ARROW_STEP[key]
  return step === undefined ? null : (index + step + count) % count
}
