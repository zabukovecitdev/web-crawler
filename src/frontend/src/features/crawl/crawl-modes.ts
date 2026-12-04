import { FileText, Globe, Map, Network, type LucideIcon } from 'lucide-react'
import { formatNumber } from '@/lib/format'
import type { CrawlLimits, CrawlModeInfo, CrawlOverridable, CreateCrawlRequest } from '@/types/api'

const ICONS: Record<string, LucideIcon> = { page: FileText, site: Map, spider: Network }

export function modeIcon(name: string): LucideIcon {
  return ICONS[name] ?? Globe
}

export function modeTitle(name: string, modes: CrawlModeInfo[] | undefined): string {
  const title = modes?.find((mode) => mode.name === name)?.title
  return title ? title : name
}

export type CrawlForm = { url: string; useJsRendering: boolean; linkLimit: string; maxDepth: string; followExternalLinks: boolean }
export type FormErrors = { url: string | null; linkLimit: string | null; maxDepth: string | null }

const numberText = (value: number | null): string => (value === null ? '' : String(value))

export function canOverride(mode: CrawlModeInfo, name: CrawlOverridable): boolean {
  return mode.overridable.includes(name)
}

export function initialForm(mode: CrawlModeInfo, url = ''): CrawlForm {
  const { settings } = mode
  return {
    url,
    useJsRendering: false,
    linkLimit: numberText(settings.maxUrls),
    maxDepth: numberText(settings.maxDepth),
    followExternalLinks: settings.followExternalLinks,
  }
}

export function settingsNote(mode: CrawlModeInfo, limits: CrawlLimits): string | null {
  const { settings } = mode
  if (settings.result === 'page') {
    return null
  }
  const stays = settings.followExternalLinks ? '' : 'Stays on this host.'
  const stops = settings.maxUrls === null ? `Stops at ${formatNumber(limits.maxUrlsPerJob)} pages.` : ''
  return [stays, stops].filter((part) => part !== '').join(' ') || null
}

export function hasNumberFields(mode: CrawlModeInfo): boolean {
  return canOverride(mode, 'linkLimit') || canOverride(mode, 'maxDepth')
}

export function limitHint(mode: CrawlModeInfo, limits: CrawlLimits): string {
  const range = `${formatNumber(1)} to ${formatNumber(limits.maxLinkLimit)}`
  return mode.settings.maxUrls === null ? `Leave empty for the limit of the server. Otherwise ${range}.` : `Stops after this many links, ${range}.`
}

export function depthHint(mode: CrawlModeInfo, limits: CrawlLimits): string {
  const range = `${formatNumber(0)} to ${formatNumber(limits.maxDepth)}`
  return mode.settings.maxDepth === null ? `Leave empty for no depth limit. Otherwise ${range}.` : `Links away from the first page, ${range}.`
}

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

type Range = { min: number; max: number }

function validateNumber(value: string, label: string, range: Range, initial: number | null): string | null {
  if (value.trim() === '' && initial === null) {
    return null
  }
  const number = Number(value)
  const valid = value.trim() !== '' && Number.isInteger(number) && number >= range.min && number <= range.max
  return valid ? null : `${label} must be a whole number from ${formatNumber(range.min)} to ${formatNumber(range.max)}.`
}

export function validateForm(mode: CrawlModeInfo, form: CrawlForm, limits: CrawlLimits): FormErrors {
  const { settings } = mode
  const linkLimit = { min: 1, max: limits.maxLinkLimit }
  const depth = { min: 0, max: limits.maxDepth }
  return {
    url: validateUrl(form.url),
    linkLimit: canOverride(mode, 'linkLimit') ? validateNumber(form.linkLimit, 'Link limit', linkLimit, settings.maxUrls) : null,
    maxDepth: canOverride(mode, 'maxDepth') ? validateNumber(form.maxDepth, 'Depth', depth, settings.maxDepth) : null,
  }
}

export function hasErrors(errors: FormErrors): boolean {
  return Object.values(errors).some((error) => error !== null)
}

function changedNumber(allowed: boolean, value: string, initial: number | null): number | undefined {
  if (!allowed || value.trim() === '') {
    return undefined
  }
  const number = Number(value)
  return number === initial ? undefined : number
}

function changedFlag(allowed: boolean, value: boolean, initial: boolean): boolean | undefined {
  return allowed && value !== initial ? value : undefined
}

export function buildCrawlRequest(mode: CrawlModeInfo, form: CrawlForm): CreateCrawlRequest {
  const { settings } = mode
  return {
    mode: mode.name,
    url: form.url.trim(),
    useJsRendering: form.useJsRendering,
    linkLimit: changedNumber(canOverride(mode, 'linkLimit'), form.linkLimit, settings.maxUrls),
    maxDepth: changedNumber(canOverride(mode, 'maxDepth'), form.maxDepth, settings.maxDepth),
    followExternalLinks: changedFlag(canOverride(mode, 'followExternalLinks'), form.followExternalLinks, settings.followExternalLinks),
  }
}

const ARROW_STEP: Record<string, number> = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }

export function nextModeIndex(key: string, index: number, count: number): number | null {
  const step = ARROW_STEP[key]
  return step === undefined ? null : (index + step + count) % count
}
