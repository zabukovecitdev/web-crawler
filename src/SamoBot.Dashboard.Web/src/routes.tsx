import { lazy } from 'react'
import { Navigate, Route, Routes } from 'react-router-dom'
import { AppShell } from '@/components/layout/AppShell'
import { LoginPage } from '@/features/auth/LoginPage'
import { ProtectedRoute } from '@/features/auth/ProtectedRoute'

const CrawlDetailPage = lazy(() =>
  import('@/features/crawls/CrawlDetailPage').then((m) => ({ default: m.CrawlDetailPage })),
)
const CrawlsPage = lazy(() => import('@/features/crawls/CrawlsPage').then((m) => ({ default: m.CrawlsPage })))

export function AppRoutes() {
  return (
    <Routes>
      <Route path="/login" element={<LoginPage />} />
      <Route element={<ProtectedRoute />}>
        <Route element={<AppShell />}>
          <Route path="/" element={<CrawlsPage />} />
          <Route path="/crawls" element={<Navigate to="/" replace />} />
          <Route path="/crawls/:crawlId" element={<CrawlDetailPage />} />
        </Route>
      </Route>
      <Route path="*" element={<Navigate to="/" replace />} />
    </Routes>
  )
}
