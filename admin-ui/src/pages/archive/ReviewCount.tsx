import { createContext, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { api, subscribeAdminEvents } from '../../api'
import { createSingleFlightPoller } from '../../lib/singleFlightPoller'
import { useRequestSlot } from '../../lib/useRequestSlot'

export const ReviewCount = createContext<{ count?: number; refresh: () => void }>({ refresh: () => {} })

export function useReviewCount(admin: boolean) {
  const [count, setCount] = useState<number>()
  const slot = useRequestSlot()
  const adminRef = useRef(admin)
  adminRef.current = admin

  const readCount = useCallback(async () => {
    if (!adminRef.current || !api.isLoggedIn()) return
    const req = slot.begin()
    try {
      const page = await api.archive.jobs({ Status: 'needs_confirmation', Limit: 1 }, req.signal)
      if (req.isCurrent()) {
        setCount(page.TotalRecordCount)
      }
    } catch (error) {
      if (!req.isCurrent()) return
      setCount(undefined)
      console.warn('无法读取归档待确认数量', error)
      throw error
    }
  }, [slot])

  const poller = useMemo(() => createSingleFlightPoller(() => readCount(), 60_000), [readCount])

  const refresh = useCallback(() => {
    if (!adminRef.current || !api.isLoggedIn()) return
    poller.refresh(true)
  }, [poller])

  useEffect(() => {
    if (!admin || !api.isLoggedIn()) {
      slot.invalidate()
      poller.setPolling(false)
      poller.stop()
      setCount(undefined)
      return
    }
    poller.start()
    poller.setPolling(true)
    const unsubscribe = subscribeAdminEvents(event => {
      if (
        event.MessageType === 'LibraryChanged' ||
        event.MessageType === 'AdminEventsReconnected'
      ) {
        poller.refresh()
      }
    })
    return () => {
      unsubscribe()
      poller.setPolling(false)
      poller.stop()
      slot.invalidate()
    }
  }, [admin, poller, slot])

  return { count, refresh }
}
