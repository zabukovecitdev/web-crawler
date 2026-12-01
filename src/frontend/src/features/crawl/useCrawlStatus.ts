import { useQuery } from '@tanstack/react-query'
import { crawlKeys, fetchCrawlStatus } from './crawl-api'
import { nextPoll } from './crawl-status'

export function useCrawlStatus(token: string) {
  return useQuery({
    queryKey: crawlKeys.status(token),
    queryFn: () => fetchCrawlStatus(token),
    refetchInterval: (query) => nextPoll(query.state.data),
  })
}
