import { authHandlers } from './auth'
import { crawlsHandlers } from './crawls'

export const handlers = [...authHandlers, ...crawlsHandlers]
