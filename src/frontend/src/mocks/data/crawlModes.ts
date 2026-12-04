import type { CrawlModeInfo, CrawlModes, CrawlSettings } from '@/types/api'

export const LEGACY_SETTINGS: CrawlSettings = {
  maxDepth: null,
  maxUrls: null,
  maxRedirects: 5,
  followExternalLinks: false,
  seedFromSitemap: false,
  redirectScope: 'samehost',
  result: 'progress',
}

export const CRAWL_MODES: CrawlModes = {
  limits: { maxUrlsPerJob: 50_000, maxLinkLimit: 10_000, maxDepth: 10 },
  modes: [
    {
      name: 'page',
      title: 'Single page',
      line: 'Fetch one page and get it as Markdown.',
      settings: { ...LEGACY_SETTINGS, maxDepth: 0, redirectScope: 'anyhost', result: 'page' },
      overridable: [],
    },
    {
      name: 'site',
      title: 'Whole site',
      line: 'Index every page of one site, starting from its sitemap.',
      settings: { ...LEGACY_SETTINGS, seedFromSitemap: true, redirectScope: 'wwwvariant' },
      overridable: ['maxDepth', 'linkLimit'],
    },
    {
      name: 'spider',
      title: 'Spider',
      line: 'Follow links outward, up to a limit.',
      settings: { ...LEGACY_SETTINGS, maxDepth: 3, maxUrls: 500, followExternalLinks: true },
      overridable: ['maxDepth', 'linkLimit', 'followExternalLinks'],
    },
  ],
}

export function modeOf(name: string): CrawlModeInfo | undefined {
  return CRAWL_MODES.modes.find((mode) => mode.name === name)
}

export function jobSettings(mode: string, maxDepth: number | null, maxUrls: number | null): CrawlSettings {
  return { ...(modeOf(mode)?.settings ?? LEGACY_SETTINGS), maxDepth, maxUrls }
}
