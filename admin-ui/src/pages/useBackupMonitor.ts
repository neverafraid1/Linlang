import { useEffect, useRef, useState } from 'react'
import { api, type BackupListResponse, type BackupStatus } from '../api'
import { retryDelay, transient } from '../lib/httpError'
import {
  backupControls, observeBackup, submitBackupOnce, track,
  type BackupState, type Checking, type Submission,
} from './backupMonitorLogic'

export function useBackupMonitor(visible: boolean, afterRestore: (discardDrafts: boolean) => Promise<boolean>) {
  const [backups, setBackups] = useState<BackupListResponse | null>(null)
  const [state, setState] = useState<BackupState>({ phase: 'idle' })
  const active = useRef<BackupState | null>(state)
  const timer = useRef<number | undefined>(undefined)
  const reload = useRef(afterRestore)
  reload.current = afterRestore

  // The active state object owns its request, including across settings tab changes.
  function enter(next: BackupState) {
    window.clearTimeout(timer.current)
    active.current = next
    setState(next)
  }

  async function inspect(check: Checking, reconcile = false, failures = 0) {
    if (active.current !== check) return
    try {
      const response = await api.getBackups()
      if (active.current !== check) return
      const { state: next, refresh } = observeBackup(check, response.Status, reconcile)
      setBackups(response)
      if (refresh) {
        if (!await reload.current(refresh === 'discard')) throw new Error('无法核对恢复后的设置')
        if (active.current !== check) return
      }
      enter(next)
      if (next.phase === 'tracking' || next.phase === 'awaiting_restart') {
        timer.current = window.setTimeout(() => void inspect(next), 1500)
      }
    } catch (reason) {
      if (active.current !== check) return
      if (transient(reason) && failures < 5) {
        const retry = { ...check, notice: '正在重新连接并确认备份状态…' }
        enter(retry)
        timer.current = window.setTimeout(() => void inspect(retry, reconcile, failures + 1),
          retryDelay(failures + 1, reason))
        return
      }
      const message = reason instanceof Error ? reason.message : '无法读取备份状态'
      enter({ phase: 'unresolved', expected: check.expected, problem: '已停止自动检查，' + message, canReconcile: false })
    }
  }

  function checkStatus(reconcile: boolean) {
    const current = active.current
    if (!current || (current.phase !== 'unresolved' && backupControls(current).busy)) return
    if (reconcile && !backupControls(current).canReconcile) return
    const check = track(current.phase === 'unresolved' ? current.expected : null)
    enter(check)
    void inspect(check, reconcile)
  }

  useEffect(() => {
    active.current = state
    return () => {
      active.current = null
      window.clearTimeout(timer.current)
    }
  }, [])

  useEffect(() => {
    if (visible && active.current?.phase === 'idle' && !active.current.problem) checkStatus(false)
  }, [visible])

  async function submit(post: () => Promise<BackupStatus | void>, restoreName?: string) {
    if (!active.current || backupControls(active.current).busy) return false
    const submission: Submission = {
      phase: 'submitting',
      expected: { kind: 'intent', restoreName, previousStart: backups?.Status.StartedAt },
    }
    enter(submission)
    const result = await submitBackupOnce(submission, post)
    if (active.current !== submission) return false
    if (result.status) {
      const status = result.status
      setBackups(current => ({ Backups: current?.Backups ?? [], Status: status }))
    }
    enter(result.state)
    if (result.state.phase === 'tracking') void inspect(result.state)
    return result.accepted
  }

  return {
    backups, state, submit, ...backupControls(state),
    recheck: () => checkStatus(false),
    reconcile: () => checkStatus(true),
  }
}
