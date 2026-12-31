import { useEffect, useRef, useState } from 'react'
import { api, type BackupListResponse, type BackupStatus } from '../api'
import { ApiError, retryDelay, transient } from '../lib/httpError'

type Operation = Pick<BackupStatus, 'Operation' | 'BackupName' | 'StartedAt'> & {
  previousStart?: string | null
}

function sameOperation(expected: Operation, status: BackupStatus) {
  if (expected.Operation !== status.Operation || !status.StartedAt) return false
  // The archive name is assigned to a backup only after the file is published.
  if (expected.Operation === 'restore' && expected.BackupName !== status.BackupName) return false
  return expected.StartedAt
    ? expected.StartedAt === status.StartedAt
    : expected.previousStart !== status.StartedAt
}

// Requests belong to the operation, even when the user switches settings tabs.
// A new submission or manual recheck supersedes every earlier status response.
export function useBackupMonitor(visible: boolean, afterRestore: (discardDrafts: boolean) => Promise<boolean>) {
  const [backups, setBackups] = useState<BackupListResponse | null>(null)
  const [busy, setBusy] = useState(false)
  const [operation, setOperation] = useState<Operation | null>(null)
  const [problem, setProblem] = useState('')
  const [notice, setNotice] = useState('')
  const sequence = useRef(0)
  const timer = useRef<number | undefined>(undefined)
  const reload = useRef(afterRestore)
  reload.current = afterRestore

  function begin() {
    window.clearTimeout(timer.current)
    setProblem('')
    setNotice('')
    return ++sequence.current
  }

  async function inspect(seq: number, expected: Operation | null, failures = 0, checks = 0) {
    if (seq !== sequence.current) return
    try {
      const response = await api.getBackups()
      if (seq !== sequence.current) return
      const status = response.Status
      if (typeof status?.Running !== 'boolean') throw new Error('备份状态无效')
      setBackups(response)
      setProblem('')
      setNotice('')
      if (expected && !sameOperation(expected, status)) {
        if (!expected.StartedAt) {
          // A lost POST response can race the first GET. An old terminal record
          // (even one for the same archive) cannot resolve the new intent.
          if (checks >= 5) throw new Error('尚未找到本次恢复记录，请确认服务器状态')
          setNotice('尚未找到本次恢复记录，正在继续核对服务器状态…')
          timer.current = window.setTimeout(() => void inspect(seq, expected, 0, checks + 1), 1500)
          return
        }
        if (expected.Operation !== 'restore') {
          setOperation(null)
          setProblem('原操作状态未知，请重新核对服务器状态')
          return
        }
        if (status.Running) throw new Error('另一操作正在运行，原恢复结果未知')
        // Operation history is in memory and is reset by a process restart.
        const restarted = status.Operation === null
        if (!await reload.current(restarted)) throw new Error('无法核对恢复后的设置')
        if (seq !== sequence.current) return
        setOperation(null)
        setNotice(restarted ? '服务端已无运行记录，已刷新配置。请核对恢复结果。'
          : '原恢复结果未知，已刷新配置并保留草稿。请核对后再保存。')
        return
      }
      if (status.Running) {
        if (!status.StartedAt || !['backup', 'restore', 'upload'].includes(status.Operation ?? '')) {
          throw new Error('无法识别备份任务')
        }
        setOperation(status)
        timer.current = window.setTimeout(() => void inspect(seq, status), 1500)
        return
      }
      if (expected?.Operation === 'restore') {
        setOperation(status)
        if (status.Message === 'Restore completed. Server is restarting') {
          if (checks >= 20) throw new Error('仍在等待服务重启，请手动确认')
          setNotice('恢复完成，正在等待服务重启…')
          timer.current = window.setTimeout(() => void inspect(seq, status, 0, checks + 1), 1500)
          return
        }
        // The server doesn't expose the stage of a failure. Re-read the base
        // even after a possible rollback, retaining drafts unless success is known.
        const message = status.Message
        const completed = message === 'Restore completed'
          || message === 'Restore completed. Restart the server before serving requests'
        if (!await reload.current(completed)) throw new Error('无法核对恢复后的设置')
        if (seq !== sequence.current) return
        if (completed) setNotice(message)
        else setProblem((message?.startsWith('Backup operation') ? '恢复失败：' : '恢复结果未确认：')
          + (message || '服务器未返回结果') + '。已刷新配置并保留草稿，请核对后再保存。')
      }
      setOperation(null)
    } catch (reason) {
      if (seq !== sequence.current) return
      const message = reason instanceof Error ? reason.message : '无法读取备份状态'
      if (transient(reason) && failures < 5) {
        setNotice('正在重新连接并确认备份状态…')
        timer.current = window.setTimeout(() => void inspect(seq, expected, failures + 1, checks),
          retryDelay(failures + 1, reason))
      } else {
        setNotice('')
        setProblem('已停止自动检查，' + message)
      }
    }
  }

  function recheck() {
    if (!busy) void inspect(begin(), operation)
  }

  useEffect(() => {
    if (visible && !operation && !busy && !problem) recheck()
  }, [visible])

  useEffect(() => () => {
    sequence.current++
    window.clearTimeout(timer.current)
  }, [])

  async function submit(action: () => Promise<BackupStatus | void>, restoreName?: string) {
    if (busy || operation || problem) return false
    const seq = begin()
    const intent = restoreName ? {
      Operation: 'restore', BackupName: restoreName, StartedAt: null, previousStart: backups?.Status.StartedAt,
    } : null
    setBusy(true)
    setOperation(intent)
    try {
      const status = await action()
      if (seq !== sequence.current) return false
      if (intent && (!status || typeof status.Running !== 'boolean' || !sameOperation(intent, status))) {
        throw new Error('恢复响应无效')
      }
      if (status) {
        setBackups(current => ({ Backups: current?.Backups ?? [], Status: status }))
        setOperation(status)
      }
      void inspect(seq, status || null)
      return true
    } catch (reason) {
      if (seq !== sequence.current) return false
      const rejected = reason instanceof ApiError && reason.status >= 400 && reason.status < 500 && reason.status !== 408
      if (intent && !rejected) {
        // A transport, body or decoding failure can follow a committed POST.
        setNotice('恢复请求结果未确认，正在核对服务器状态…')
        void inspect(seq, intent)
        return false
      }
      setOperation(null)
      if (!intent && transient(reason)) {
        setProblem('请求结果未确认，请检查备份状态')
        return false
      }
      throw reason
    } finally {
      if (seq === sequence.current) setBusy(false)
    }
  }

  return {
    backups, submit, recheck, notice, problem,
    busy: busy || !!operation || !!problem,
    restoring: operation?.Operation === 'restore',
  }
}
