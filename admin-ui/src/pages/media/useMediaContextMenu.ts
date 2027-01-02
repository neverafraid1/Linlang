import { useEffect, useLayoutEffect, useRef, useState, type MouseEvent as ReactMouseEvent } from 'react'
import { api, subscribeAdminEvents, type BaseItem } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { metadataRefreshResult } from '../../lib/identification'
import { useCurrentUser } from '../../lib/useCurrentUser'
import { invalidateUserMediaStateCaches } from '../../lib/viewCache'
import type { Library } from './mediaViews'
import type { MediaBrowseResults } from './useMediaBrowseResults'

const MAX_TRACKED_CONTEXT_REFRESHES = 128

interface PendingContextRefresh {
  timer: number | undefined
  timedOut: boolean
  settledByWs: boolean
}

function evictOldestPendingIfNeeded(pending: Map<string, PendingContextRefresh>) {
  if (pending.size < MAX_TRACKED_CONTEXT_REFRESHES) return
  let victimKey: string | undefined
  for (const [id, entry] of pending) {
    if (entry.timedOut) {
      victimKey = id
      break
    }
  }
  if (victimKey === undefined) {
    victimKey = pending.keys().next().value
  }
  if (victimKey !== undefined) {
    const victim = pending.get(victimKey)
    if (victim?.timer !== undefined) window.clearTimeout(victim.timer)
    pending.delete(victimKey)
  }
}

export function useMediaContextMenu(browseViewKey: string, results: MediaBrowseResults) {
  const { toast } = useFeedback()
  const { isAdmin } = useCurrentUser()
  const [contextMenu, setContextMenu] = useState<{ item: BaseItem; library?: Library; x: number; y: number } | null>(null)
  const pendingContextRefreshes = useRef(new Map<string, PendingContextRefresh>())
  const { items, librarySections, canAct, stillActionable, reloadIfActive } = results

  useEffect(() => {
    setContextMenu(null)
  }, [browseViewKey, canAct])

  useEffect(() => {
    if (!contextMenu) return
    const close = () => setContextMenu(null)
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') close()
    }
    window.addEventListener('click', close)
    window.addEventListener('keydown', onKeyDown)
    window.addEventListener('scroll', close, true)
    window.addEventListener('resize', close)
    return () => {
      window.removeEventListener('click', close)
      window.removeEventListener('keydown', onKeyDown)
      window.removeEventListener('scroll', close, true)
      window.removeEventListener('resize', close)
    }
  }, [contextMenu])

  function openContextMenu(item: BaseItem, event: ReactMouseEvent<HTMLDivElement>, library?: Library) {
    event.preventDefault()
    event.stopPropagation()
    if (!canAct || !stillActionable()) return
    const menuWidth = 220
    const menuHeight = 290
    setContextMenu({
      item,
      library,
      x: Math.max(8, Math.min(event.clientX, window.innerWidth - menuWidth - 8)),
      y: Math.max(8, Math.min(event.clientY, window.innerHeight - menuHeight - 8)),
    })
  }

  const refreshView = useRef(reloadIfActive)
  useLayoutEffect(() => {
    refreshView.current = () => {
      invalidateUserMediaStateCaches()
      reloadIfActive()
    }
  }, [reloadIfActive])

  useEffect(() => {
    if (!isAdmin) return
    const pending = pendingContextRefreshes.current
    const unsubscribe = subscribeAdminEvents(event => {
      if (event.MessageType === 'AdminEventsReconnected' && pending.size) {
        // A read on reconnect can precede completion. Keep listening until the event arrives.
        refreshView.current()
        return
      }
      const result = metadataRefreshResult(event)
      if (!result) return
      const entry = pending.get(result.id)
      if (!entry) return
      entry.settledByWs = true
      if (entry.timer !== undefined) window.clearTimeout(entry.timer)
      pending.delete(result.id)
      if (result.status === 'Failed') toast.error(result.error || '元数据刷新失败')
      else toast.success('元数据刷新完成')
      refreshView.current()
    })
    return () => {
      unsubscribe()
      pending.forEach(entry => {
        if (entry.timer !== undefined) window.clearTimeout(entry.timer)
      })
      pending.clear()
    }
  }, [isAdmin, toast])

  async function handleContextRefresh(item: BaseItem, replaceAll = false) {
    setContextMenu(null)
    const pending = pendingContextRefreshes.current
    const existing = pending.get(item.Id)
    if (!isAdmin || !stillActionable() || (existing && !existing.timedOut)) return
    if (existing?.timer !== undefined) window.clearTimeout(existing.timer)
    pending.delete(item.Id)
    evictOldestPendingIfNeeded(pending)

    const entry: PendingContextRefresh = {
      timer: undefined,
      timedOut: false,
      settledByWs: false,
    }
    // A no-op refresh may not broadcast completion. Reconcile the view at expiry,
    // while keeping the bounded entry so >90s recursive scrapes still notify on arrival.
    entry.timer = window.setTimeout(() => {
      const current = pending.get(item.Id)
      if (current !== entry) return
      current.timer = undefined
      current.timedOut = true
      refreshView.current()
    }, 90_000)
    pending.set(item.Id, entry)

    try {
      const recursive = item.Type === 'Series' || item.Type === 'Season'
      await api.refreshItemMetadata(item.Id, replaceAll, recursive)
      if (!entry.settledByWs) {
        toast.info(replaceAll ? '重新刮削请求已提交' : '刷新元数据请求已提交')
      }
    } catch (e) {
      if (pending.get(item.Id) === entry) {
        if (entry.timer !== undefined) window.clearTimeout(entry.timer)
        pending.delete(item.Id)
      }
      toast.exception(e, '刷新失败')
    }
  }

  async function handleUserState(item: BaseItem, field: 'favorite' | 'played') {
    setContextMenu(null)
    if (!stillActionable()) return
    try {
      if (field === 'favorite') {
        await api.setFavorite(item.Id, !item.UserData?.IsFavorite)
        toast.success(item.UserData?.IsFavorite ? '已取消收藏' : '已添加到收藏')
      } else {
        await api.setPlayed(item.Id, !item.UserData?.Played)
        toast.success(item.UserData?.Played ? '已标记为未播放' : '已标记为已播放')
      }
      invalidateUserMediaStateCaches()
      reloadIfActive()
    } catch (error) {
      toast.exception(error, '更新用户状态失败')
    }
  }

  const visible = canAct && contextMenu && (items.includes(contextMenu.item)
    || librarySections.some(section => section.items.includes(contextMenu.item)))

  return {
    openContextMenu,
    menu: visible ? {
      contextMenu, isAdmin, close: () => setContextMenu(null), handleContextRefresh, handleUserState,
    } : null,
  }
}
