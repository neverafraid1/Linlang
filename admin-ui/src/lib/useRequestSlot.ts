import { useLayoutEffect, useRef } from 'react'
import { createRequestSlot, type RequestSlot } from './requestSlot'

/**
 * Provides a component-scoped RequestSlot that synchronously aborts and invalidates
 * in-flight requests in the layout phase when `resetKey` changes or on unmount.
 */
export function useRequestSlot(resetKey?: unknown): RequestSlot {
  const slotRef = useRef<RequestSlot | null>(null)
  if (!slotRef.current) {
    slotRef.current = createRequestSlot()
  }
  const slot = slotRef.current
  useLayoutEffect(() => () => {
    slot.dispose()
  }, [slot, resetKey])
  return slot
}
