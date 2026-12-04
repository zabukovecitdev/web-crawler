import { useQuery } from '@tanstack/react-query'
import { crawlKeys, fetchCrawlModes } from './crawl-api'

const MODES_STALE_MS = 5 * 60_000

export function useCrawlModes() {
  return useQuery({ queryKey: crawlKeys.modes, queryFn: fetchCrawlModes, staleTime: MODES_STALE_MS })
}
