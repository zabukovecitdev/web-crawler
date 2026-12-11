import { useQuery } from '@tanstack/react-query'
import { listCrawls } from '@/features/crawls/crawls-api'

export function useLiveCrawls(): number {
  const query = useQuery({
    queryKey: ['crawls', 'live'],
    queryFn: () => listCrawls(),
    refetchInterval: 10_000,
  })
  return query.data?.items.filter((crawl) => !crawl.done).length ?? 0
}
