import { describe, expect, it } from 'vitest'
import { excludedRows, newConversationId, reasonWord, scopeWord, statusLook, toRequest } from './crawl-format'

describe('crawl-format', () => {
  it('marks only seeding and running crawls as live', () => {
    expect(statusLook('running')).toEqual({ tone: 'success', word: 'Crawling', live: true })
    expect(statusLook('seeding').live).toBe(true)
    expect(statusLook('completed').live).toBe(false)
    expect(statusLook('failed').tone).toBe('signal')
  })

  it('names the scopes', () => {
    expect(scopeWord('page')).toBe('Single page')
    expect(scopeWord('site')).toBe('Whole site')
  })

  it('turns skip reasons into words and keeps unknown ones', () => {
    expect(reasonWord('robots')).toBe('Blocked by robots.txt')
    expect(reasonWord('http-404')).toBe('HTTP 404')
    expect(reasonWord('something-new')).toBe('something-new')
  })

  it('sorts excluded reasons by count, then by name', () => {
    expect(excludedRows({ robots: 1, 'http-500': 3, empty: 1 })).toEqual([
      { reason: 'HTTP 500', count: 3 },
      { reason: 'Blocked by robots.txt', count: 1 },
      { reason: 'Empty page', count: 1 },
    ])
  })

  it('makes a fresh UUID for every conversation', () => {
    const id = newConversationId()
    expect(id).toMatch(/^[0-9a-f-]{36}$/)
    expect(newConversationId()).not.toBe(id)
  })

})

describe('toRequest', () => {
  it('sends limits only for a whole-site crawl', () => {
    const form = { url: ' https://a.example/ ', scope: 'page' as const, maxPages: '50', maxDepth: '2' }

    expect(toRequest(form, 'c-1')).toEqual({ conversationId: 'c-1', url: 'https://a.example/', scope: 'page' })
    expect(toRequest({ ...form, scope: 'site' }, 'c-1')).toEqual({
      conversationId: 'c-1',
      url: 'https://a.example/',
      scope: 'site',
      maxPages: 50,
      maxDepth: 2,
    })
    expect(toRequest({ ...form, scope: 'site', maxPages: '', maxDepth: 'x' }, 'c-1')).toEqual({
      conversationId: 'c-1',
      url: 'https://a.example/',
      scope: 'site',
      maxPages: undefined,
      maxDepth: undefined,
    })
  })
})
