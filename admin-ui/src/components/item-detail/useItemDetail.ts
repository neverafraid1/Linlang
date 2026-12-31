import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react'
import { api, type BaseItem } from '../../api'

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
  const detailRead = useRef<AbortController | null>(null)
  const mounted = useRef(true)
  const detailRequestSeq = useRef(0)
  const initialItemRef = useRef(initialItem)
  initialItemRef.current = initialItem

  useLayoutEffect(() => {
    mounted.current = true
    return () => {
      mounted.current = false
      detailRequestSeq.current++
      detailRead.current?.abort()
    }
  }, [itemId])

  const loadDetail = useCallback(async (showSpinner = false) => {
    const seq = ++detailRequestSeq.current
    detailRead.current?.abort()
    const controller = new AbortController()
    detailRead.current = controller
    if (showSpinner) setDetailLoading(true)
    setDetailError('')
    try {
      const full = await api.getItem(itemId, ITEM_FIELDS, controller.signal)
      if (!mounted.current || seq !== detailRequestSeq.current) return
      setItem(full)
    } catch (error) {
      if (!mounted.current || seq !== detailRequestSeq.current) return
      setDetailError(error instanceof Error ? error.message : '加载媒体详情失败')
    } finally {
      if (mounted.current && seq === detailRequestSeq.current) setDetailLoading(false)
    }
  }, [itemId])

  useEffect(() => {
    const preview = toBaseItem(itemId, initialItemRef.current)
    setItem(preview)
    if (initialItemComplete && preview?.Id === itemId) {
      detailRequestSeq.current++
      detailRead.current?.abort()
      setDetailLoading(false)
      setDetailError('')
    } else {
      void loadDetail(!preview)
    }
  }, [itemId, initialItemComplete, loadDetail])

  // A new detail read invalidates even a review already waiting for confirmation.
  function captureDetail() {
    const seq = detailRequestSeq.current
    return () => mounted.current && seq === detailRequestSeq.current
  }

  const notifyRefresh = useCallback(() => {
    void loadDetail(false)
    onRefresh?.()
  }, [loadDetail, onRefresh])

  return { item, detailLoading, detailError, notifyRefresh, captureDetail }
}
