import { useOutletContext } from 'react-router'
import type { CachedUserSummary } from '../api'

export interface CurrentUserContext {
  user: CachedUserSummary | null
  isAdmin: boolean
  loading: boolean
  refresh: () => void
}

export function useCurrentUser() {
  return useOutletContext<CurrentUserContext>()
}
