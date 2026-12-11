import { useInfiniteQuery, useQuery } from '@tanstack/react-query'
import type { CrawlList } from '@/types/api'
import { contentKey, crawlKey, crawlsKey, getContent, getCrawl, listCrawls } from './crawls-api'

export function anyLive(pages: CrawlList[] | undefined): boolean {
  return pages?.some((page) => page.items.some((item) => !item.done)) ?? false
}

export function useCrawlList() {
  return useInfiniteQuery({
    queryKey: crawlsKey,
    queryFn: ({ pageParam }) => listCrawls(pageParam),
    initialPageParam: null as string | null,
    getNextPageParam: (last) => last.nextCursor,
    refetchInterval: (query) => (anyLive(query.state.data?.pages) ? 5_000 : false),
  })
}

export function useCrawl(id: string) {
  return useQuery({
    queryKey: crawlKey(id),
    queryFn: () => getCrawl(id),
    refetchInterval: (query) => (query.state.data?.done ? false : 2_000),
  })
}

export function useCrawlContent(id: string, live: boolean) {
  return useInfiniteQuery({
    queryKey: contentKey(id),
    queryFn: ({ pageParam }) => getContent(id, pageParam),
    initialPageParam: null as string | null,
    getNextPageParam: (last) => (last.items.length > 0 || last.done ? last.nextCursor : null),
    refetchInterval: live ? 5_000 : false,
  })
}
