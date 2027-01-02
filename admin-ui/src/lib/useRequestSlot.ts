import { useEffect, useRef } from 'react'
import { createRequestSlot, type RequestSlot } from './requestSlot'

/**
 * Provides a component-scoped RequestSlot that automatically aborts and invalidates
 * in-flight requests on unmount (including React StrictMode double-mount cycles).
 */
export function useRequestSlot(): RequestSlot {
  const slotRef = useRef<RequestSlot | null>(null)
  if (!slotRef.current) {
    slotRef.current = createRequestSlot()
  }
  const slot = slotRef.current
  useEffect(() => () => {
    slot.dispose()
  }, [slot])
  return slot
}
