import { Activity, type LucideIcon } from 'lucide-react'

export type NavItem = {
  to: string
  label: string
  icon: LucideIcon
  match: string[]
}

export const NAV_ITEMS: NavItem[] = [{ to: '/', label: 'Crawls', icon: Activity, match: ['/crawls'] }]

export function isActive(item: NavItem, pathname: string): boolean {
  if (item.to === '/' && pathname === '/') {
    return true
  }
  return item.match.some((prefix) => pathname === prefix || pathname.startsWith(`${prefix}/`))
}
