import { describe, expect, it } from 'vitest'
import { CRAWL_MODES, modeOf } from '@/mocks/data/crawlModes'
import { JOBS } from '@/mocks/data/crawl'
import { formatNumber } from '@/lib/format'
import type { CrawlModeInfo } from '@/types/api'
import {
  buildCrawlRequest,
  canOverride,
  hasErrors,
  initialForm,
  modeIcon,
  modeTitle,
  nextModeIndex,
  settingsNote,
  validateForm,
  validateUrl,
  type CrawlForm,
} from './crawl-modes'

const { limits, modes } = CRAWL_MODES
const MODES = Object.fromEntries(modes.map((mode) => [mode.name, mode])) as Record<string, CrawlModeInfo>
const form = (mode: CrawlModeInfo, patch: Partial<CrawlForm> = {}): CrawlForm => ({ ...initialForm(mode, ' https://example.com/ '), ...patch })

describe('mode metadata', () => {
  it('takes the titles from the server and the icons from a map by name', () => {
    expect(modeTitle('site', modes)).toBe('Whole site')
    expect(modeIcon('page')).not.toBe(modeIcon('site'))
  })

  it('shows the name of a preset the server does not list, with a generic icon', () => {
    expect(modeTitle('custom', modes)).toBe('custom')
    expect(modeTitle('docs', undefined)).toBe('docs')
    expect(modeIcon('docs')).toBe(modeIcon('anything-else'))
  })

  it('knows the mode of every crawl the mock server lists', () => {
    expect(JOBS.map((job) => modeOf(job.mode)?.name)).toEqual(JOBS.map((job) => job.mode))
  })
})

describe('validateUrl', () => {
  it('accepts http and https addresses', () => {
    expect(validateUrl('https://example.com')).toBeNull()
    expect(validateUrl('http://example.com/a')).toBeNull()
  })

  it('rejects empty, relative and other schemes', () => {
    expect(validateUrl('  ')).toMatch(/Enter/)
    expect(validateUrl('example.com')).toMatch(/full web address/)
    expect(validateUrl('ftp://example.com')).toMatch(/http/)
  })
})

describe('initialForm', () => {
  it('prefills the form from the settings of the preset', () => {
    expect(initialForm(MODES.spider)).toEqual({ url: '', useJsRendering: false, linkLimit: '500', maxDepth: '3', followExternalLinks: true })
    expect(initialForm(MODES.site, 'https://a.example')).toEqual({ url: 'https://a.example', useJsRendering: false, linkLimit: '', maxDepth: '', followExternalLinks: false })
  })

  it('asks only for the settings the preset lets a request change', () => {
    expect(modes.map((mode) => [mode.name, canOverride(mode, 'linkLimit'), canOverride(mode, 'maxDepth'), canOverride(mode, 'followExternalLinks')])).toEqual([
      ['page', false, false, false],
      ['site', true, true, false],
      ['spider', true, true, true],
    ])
  })
})

describe('validateForm', () => {
  it('checks only the URL when the preset locks everything', () => {
    const bad = form(MODES.page, { linkLimit: '0', maxDepth: '99' })
    expect(hasErrors(validateForm(MODES.page, bad, limits))).toBe(false)
    expect(validateForm(MODES.page, form(MODES.page, { url: '' }), limits).url).not.toBeNull()
  })

  it.each([['0'], ['10001'], ['1.5'], ['']])('rejects the spider link limit %j', (linkLimit) => {
    expect(validateForm(MODES.spider, form(MODES.spider, { linkLimit }), limits).linkLimit).not.toBeNull()
  })

  it.each([['1'], ['10000']])('accepts the spider link limit %j', (linkLimit) => {
    expect(validateForm(MODES.spider, form(MODES.spider, { linkLimit }), limits).linkLimit).toBeNull()
  })

  it.each([['-1'], ['11'], ['x']])('rejects the spider depth %j', (maxDepth) => {
    expect(validateForm(MODES.spider, form(MODES.spider, { maxDepth }), limits).maxDepth).not.toBeNull()
  })

})

describe('validateForm with other limits', () => {
  it('accepts a depth of zero', () => {
    expect(validateForm(MODES.spider, form(MODES.spider, { maxDepth: '0' }), limits).maxDepth).toBeNull()
  })

  it('takes the ceilings from the limits of the server', () => {
    const small = { maxUrlsPerJob: 100, maxLinkLimit: 50, maxDepth: 2 }
    expect(validateForm(MODES.spider, form(MODES.spider, { linkLimit: '51', maxDepth: '3' }), small)).toMatchObject({
      linkLimit: expect.stringContaining('50'),
      maxDepth: expect.stringContaining('2'),
    })
  })

  it('accepts an empty field when the preset has no value for it', () => {
    expect(hasErrors(validateForm(MODES.site, form(MODES.site), limits))).toBe(false)
  })

  it('accepts the defaults', () => {
    expect(hasErrors(validateForm(MODES.spider, form(MODES.spider), limits))).toBe(false)
  })
})

describe('buildCrawlRequest', () => {
  it('sends only the mode, URL and rendering when nothing was changed', () => {
    expect(buildCrawlRequest(MODES.page, form(MODES.page))).toEqual({ mode: 'page', url: 'https://example.com/', useJsRendering: false })
    expect(buildCrawlRequest(MODES.spider, form(MODES.spider, { useJsRendering: true }))).toEqual({ mode: 'spider', url: 'https://example.com/', useJsRendering: true })
  })

  it('sends only the fields the user changed, as numbers', () => {
    const request = buildCrawlRequest(MODES.spider, form(MODES.spider, { linkLimit: '200', followExternalLinks: false }))
    expect(request).toEqual({ mode: 'spider', url: 'https://example.com/', useJsRendering: false, linkLimit: 200, followExternalLinks: false })
    expect(JSON.parse(JSON.stringify(request))).not.toHaveProperty('maxDepth')
  })

  it('sends a depth of zero when the user chose it', () => {
    expect(buildCrawlRequest(MODES.site, form(MODES.site, { maxDepth: '0' }))).toMatchObject({ maxDepth: 0 })
  })

  it('never sends a setting the preset locks', () => {
    const request = buildCrawlRequest(MODES.page, form(MODES.page, { linkLimit: '5', maxDepth: '2', followExternalLinks: true }))
    expect(request).toEqual({ mode: 'page', url: 'https://example.com/', useJsRendering: false })
  })
})

describe('settingsNote', () => {
  it('names the server cap for a crawl with no limit of its own that stays on its host', () => {
    expect(settingsNote(MODES.site, limits)).toBe(`Stays on this host. Stops at ${formatNumber(50_000)} pages.`)
  })

  it('has nothing to say about a single page or a spider with its own limit', () => {
    expect(settingsNote(MODES.page, limits)).toBeNull()
    expect(settingsNote(MODES.spider, limits)).toBeNull()
  })

  it('follows the cap of the server', () => {
    expect(settingsNote(MODES.site, { ...limits, maxUrlsPerJob: 777 })).toBe('Stays on this host. Stops at 777 pages.')
  })
})

describe('nextModeIndex', () => {
  it('moves with the arrow keys and wraps around', () => {
    expect(nextModeIndex('ArrowRight', 0, 3)).toBe(1)
    expect(nextModeIndex('ArrowDown', 2, 3)).toBe(0)
    expect(nextModeIndex('ArrowLeft', 0, 3)).toBe(2)
    expect(nextModeIndex('ArrowUp', 1, 3)).toBe(0)
  })

  it('ignores other keys', () => {
    expect(nextModeIndex('Enter', 0, 3)).toBeNull()
  })
})
