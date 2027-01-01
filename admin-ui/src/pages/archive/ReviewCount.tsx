import { createContext, useCallback, useEffect, useRef, useState } from 'react'
import { api } from '../../api'

export const ReviewCount = createContext<{ count?: number; refresh: () => void }>({ refresh: () => {} })

export function useReviewCount(admin: boolean) {
  const [count, setCount] = useState<number>()
  const active = useRef<AbortController | null>(null)
  const refresh = useCallback(() => {
    if (!admin) return
    active.current?.abort()
    const controller = new AbortController()
    active.current = controller
    void api.archive.jobs({ Status: 'needs_confirmation', Limit: 1 }, controller.signal)
      .then(page => { if (!controller.signal.aborted) setCount(page.TotalRecordCount) })
      .catch(error => {
        if (controller.signal.aborted) return
        setCount(undefined)
        console.warn('无法读取归档待确认数量', error)
      })
      .finally(() => { if (active.current === controller) active.current = null })
  }, [admin])

  useEffect(() => {
    if (!admin) {
      setCount(undefined)
      return
    }
    refresh()
    const update = () => { if (!document.hidden && !active.current) refresh() }
    document.addEventListener('visibilitychange', update)
    const timer = window.setInterval(update, 60000)
    return () => {
      active.current?.abort()
      document.removeEventListener('visibilitychange', update)
      window.clearInterval(timer)
    }
  }, [admin, refresh])
  return { count, refresh }
}
