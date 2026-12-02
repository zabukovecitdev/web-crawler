import { describe, expect, it } from 'vitest'
import { JOBS } from '@/mocks/data/crawl'
import type { CrawlMode } from '@/types/api'
import { buildCrawlRequest, CRAWL_MODES, DEFAULT_SETTINGS, hasErrors, modeInfo, modeLabel, nextModeIndex, validateSettings, validateUrl, type CrawlSettings } from './crawl-modes'

const settings = (patch: Partial<CrawlSettings> = {}): CrawlSettings => ({ ...DEFAULT_SETTINGS, url: ' https://example.com/ ', ...patch })

describe('mode metadata', () => {
  it('lists the three modes in order with their submit labels', () => {
    expect(CRAWL_MODES.map((info) => [info.mode, info.title, info.submit])).toEqual([
      ['page', 'Single page', 'Get page'],
      ['site', 'Whole site', 'Index site'],
      ['spider', 'Spider', 'Start spider'],
    ])
  })

  it.each(['page', 'site', 'spider'] as const)('maps the server value %s to its own mode', (mode) => {
    expect(modeInfo(mode)?.mode).toBe(mode)
  })

  it('does not fall back to another mode for a value it does not know', () => {
    expect(modeInfo('Spider' as CrawlMode)).toBeUndefined()
  })

  it('labels a preset the dashboard has no card for with its own name', () => {
    expect(modeLabel('custom')).toBe('Custom')
    expect(modeLabel('docs')).toBe('Docs')
    expect(modeLabel('site')).toBe('Whole site')
  })

  it('knows the mode of every crawl the mock server lists', () => {
    expect(JOBS.map((job) => modeInfo(job.mode)?.mode)).toEqual(JOBS.map((job) => job.mode))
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

describe('validateSettings', () => {
  it('checks only the URL for page and site', () => {
    const bad = settings({ linkLimit: '0', maxDepth: '99' })
    expect(hasErrors(validateSettings('page', bad))).toBe(false)
    expect(hasErrors(validateSettings('site', bad))).toBe(false)
    expect(validateSettings('page', settings({ url: '' })).url).not.toBeNull()
  })

  it.each([['0'], ['10001'], ['1.5'], ['']])('rejects the spider link limit %j', (linkLimit) => {
    expect(validateSettings('spider', settings({ linkLimit })).linkLimit).not.toBeNull()
  })

  it.each([['1'], ['10000']])('accepts the spider link limit %j', (linkLimit) => {
    expect(validateSettings('spider', settings({ linkLimit })).linkLimit).toBeNull()
  })

  it.each([['0'], ['11'], ['x']])('rejects the spider depth %j', (maxDepth) => {
    expect(validateSettings('spider', settings({ maxDepth })).maxDepth).not.toBeNull()
  })

  it('accepts the defaults', () => {
    expect(hasErrors(validateSettings('spider', settings()))).toBe(false)
  })
})

describe('buildCrawlRequest', () => {
  it('sends only the mode, URL and rendering for page and site', () => {
    expect(buildCrawlRequest('page', settings())).toEqual({ mode: 'page', url: 'https://example.com/', useJsRendering: false })
    expect(buildCrawlRequest('site', settings({ useJsRendering: true }))).toEqual({ mode: 'site', url: 'https://example.com/', useJsRendering: true })
  })

  it('adds the limit and depth as numbers for spider', () => {
    expect(buildCrawlRequest('spider', settings({ linkLimit: '200', maxDepth: '2' }))).toEqual({
      mode: 'spider',
      url: 'https://example.com/',
      useJsRendering: false,
      linkLimit: 200,
      maxDepth: 2,
    })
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
