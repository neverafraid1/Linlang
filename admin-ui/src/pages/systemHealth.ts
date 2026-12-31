import { isPathSegment } from '../lib/urls.js'
import type { SystemHealthItem } from '../api'

export function healthReport(items: SystemHealthItem[]) {
  if (!Array.isArray(items) || !items.length) throw new Error('服务器没有返回体检项目')
  const errors = items.filter(item => item.Status === 'Error')
  const skipped = items.filter(item => item.Status === 'Skipped')
  const passed = items.filter(item => item.Status === 'Ok')
  if (errors.length + skipped.length + passed.length !== items.length) throw new Error('体检报告含未知状态')
  return {
    items: [...errors, ...skipped, ...passed],
    errors: errors.length,
    skipped: skipped.length,
    passed: passed.length,
  }
}

export function healthAction({ Kind, Id, Status }: SystemHealthItem) {
  if (Status !== 'Error') return null
  switch (Kind) {
    case 'Task':
      if (Id && isPathSegment(Id)) return { label: '查看任务', to: `/tasks?${new URLSearchParams({ task: Id })}` }
      break
    case 'SmartCollection':
      // A malformed rule can prevent the rules list from loading. Its BoxSet
      // is still addressable by ID, independent of rule deserialization.
      if (Id) return { label: '查看合集', to: `/media?${new URLSearchParams({ item: Id })}` }
      break
    case 'Mount':
      return { label: '管理媒体库', to: '/libraries' }
    case 'Tmdb':
      return { label: '元数据设置', to: '/settings?section=metadata' }
  }
  return { label: '查看日志', to: '/logs' }
}
