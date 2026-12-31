import { useCallback, useLayoutEffect, useRef, useState } from 'react'
import {
  commitQuery, failQuery, initialQuery, queryResults, startQuery,
  type PageData, type PageRequest, type PageSnapshot,
} from './paginatedQuery.js'

export function usePaginatedQuery<T>(queryKey: string, page: number, initial?: PageSnapshot<T>) {
  const [state, setState] = useState(() => initialQuery(initial))
  const pending = useRef<PageRequest | null>(null)
  const actionable = useRef<PageSnapshot<T> | null>(null)
  const results = queryResults(state, { queryKey, page })

  useLayoutEffect(() => () => { pending.current = null }, [queryKey, page])
  useLayoutEffect(() => {
    actionable.current = results.canAct ? results.current : null
    return () => { actionable.current = null }
  }, [results.current, results.canAct])

  const begin = useCallback(() => {
    const request = { queryKey, page }
    pending.current = request
    actionable.current = null
    setState(prev => startQuery(prev, request))
    return {
      current: () => pending.current === request,
      commit(data: PageData<T>) {
        if (pending.current === request) setState(prev => commitQuery(prev, request, data))
      },
      fail(error: string) {
        if (pending.current === request) setState(prev => failQuery(prev, request, error))
      },
    }
  }, [queryKey, page])

  const restore = useCallback((snapshot: PageSnapshot<T>) => {
    if (snapshot.queryKey !== queryKey || snapshot.page !== page) return
    pending.current = null
    setState(initialQuery(snapshot))
  }, [queryKey, page])

  const update = useCallback((change: (data: PageData<T>) => PageData<T>) => {
    setState(prev => {
      const { current } = queryResults(prev, { queryKey, page })
      return current ? { ...prev, committed: { ...current, ...change(current) } } : prev
    })
  }, [queryKey, page])

  // Confirmations can outlive both their page and the row they were opened for.
  const stillActionable = () => !!results.current && actionable.current === results.current
  return { ...results, begin, restore, update, stillActionable, committed: state.committed }
}
