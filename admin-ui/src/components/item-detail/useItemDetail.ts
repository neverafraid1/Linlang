import { useCallback, useEffect, useRef, useState } from 'react'
import { api, type BaseItem } from '../../api'
import { useRequestSlot } from '../../lib/useRequestSlot'

export const ITEM_FIELDS = [
  'Overview',
  'RunTimeTicks',
  'OfficialRating',
  'CommunityRating',
  'Genres',
  'Studios',
  'People',
  'ProviderIds',
  'MediaStreams',
  'MediaSources',
  'Path',
  'Container',
  'Size',
  'Width',
  'Height',
  'Tagline',
  'ChildCount',
  'RecursiveItemCount',
  'EndDate',
  'Status',
  'DateModified',
].join(',')

function toBaseItem(itemId: string, candidate?: Partial<BaseItem> | null): BaseItem | null {
  if (!candidate) return null
  return {
    ...candidate,
    Id: candidate.Id || itemId,
    Name: candidate.Name || '',
    Type: candidate.Type || 'Movie',
  }
}

export function useItemDetail(
  itemId: string,
  initialItem: Partial<BaseItem> | null | undefined,
  initialItemComplete: boolean,
  onRefresh?: () => void,
) {
  const [item, setItem] = useState<BaseItem | null>(() => toBaseItem(itemId, initialItem))
  const [detailLoading, setDetailLoading] = useState(true)
  const [detailError, setDetailError] = useState('')
  const detailSlot = useRequestSlot(itemId)
  const initialItemRef = useRef(initialItem)
  initialItemRef.current = initialItem

  const loadDetail = useCallback(async (showSpinner = false) => {
    const req = detailSlot.begin()
    if (showSpinner) setDetailLoading(true)
    setDetailError('')
    try {
      const full = await api.getItem(itemId, ITEM_FIELDS, req.signal)
      if (!req.isCurrent()) return
      setItem(full)
    } catch (error) {
      if (!req.isCurrent()) return
      setDetailError(error instanceof Error ? error.message : '加载媒体详情失败')
    } finally {
      if (req.isCurrent()) setDetailLoading(false)
    }
  }, [detailSlot, itemId])

  useEffect(() => {
    const preview = toBaseItem(itemId, initialItemRef.current)
    setItem(preview)
    if (initialItemComplete && preview?.Id === itemId) {
      detailSlot.invalidate()
      setDetailLoading(false)
      setDetailError('')
    } else {
      void loadDetail(!preview)
    }
  }, [detailSlot, itemId, initialItemComplete, loadDetail])

  // A new detail read invalidates even a review already waiting for confirmation.
  function captureDetail() {
    const rev = detailSlot.current()
    return () => detailSlot.isCurrent(rev)
  }

  const notifyRefresh = useCallback(() => {
    void loadDetail(false)
    onRefresh?.()
  }, [loadDetail, onRefresh])

  return { item, detailLoading, detailError, notifyRefresh, captureDetail }
}
