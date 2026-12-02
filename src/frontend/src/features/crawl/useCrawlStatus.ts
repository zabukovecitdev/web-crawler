import { useQuery } from '@tanstack/react-query'
import { crawlKeys, fetchCrawlStatus } from './crawl-api'
import { nextPoll } from './crawl-status'

export function useCrawlStatus(token: string, paused = false) {
  return useQuery({
    queryKey: crawlKeys.status(token),
    queryFn: () => fetchCrawlStatus(token),
    refetchInterval: (query) => (paused ? false : nextPoll(query.state.data)),
  })
}
