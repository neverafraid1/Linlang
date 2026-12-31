import type { BackupStatus } from '../api'
import { ApiError } from '../lib/httpError.js'

type Intent = { kind: 'intent'; restoreName?: string; previousStart?: string | null }
type Observed = { kind: 'observed'; status: BackupStatus }
type Expected = Intent | Observed | null

export type Submission = { phase: 'submitting'; expected: Intent }
export type Checking =
  | { phase: 'tracking'; expected: Expected; checks: number; notice?: string }
  | { phase: 'awaiting_restart'; expected: Observed; checks: number; notice: string }
export type BackupState =
  | { phase: 'idle'; notice?: string; problem?: string }
  | Submission
  | Checking
  | { phase: 'unresolved'; expected: Expected; problem: string; canReconcile: boolean }
  | { phase: 'rejected'; problem: string }

export function backupControls(state: BackupState) {
  const expected = 'expected' in state ? state.expected : null
  return {
    busy: state.phase !== 'idle' && state.phase !== 'rejected',
    restoring: expected?.kind === 'intent' ? !!expected.restoreName : expected?.status.Operation === 'restore',
    canReconcile: state.phase === 'unresolved' && state.canReconcile,
    notice: 'notice' in state ? state.notice : undefined,
    problem: 'problem' in state ? state.problem : undefined,
  }
}

export function isBackupRejection(reason: unknown): reason is ApiError {
  return reason instanceof ApiError && (
    (reason.status >= 400 && reason.status < 500 && reason.status !== 408) ||
    (reason.status === 503 && reason.code === 'ServiceUnavailable')
  )
}

function matches(expected: NonNullable<Expected>, status: BackupStatus) {
  if (!status.StartedAt) return false
  if (expected.kind === 'intent') {
    return !!expected.restoreName && status.Operation === 'restore' &&
      status.BackupName === expected.restoreName && status.StartedAt !== expected.previousStart
  }
  const previous = expected.status
  // A backup only acquires its archive name when the file is published.
  return status.Operation === previous.Operation && status.StartedAt === previous.StartedAt &&
    (status.Operation !== 'restore' || status.BackupName === previous.BackupName)
}

export function track(expected: Expected = null): Checking {
  return { phase: 'tracking', expected, checks: 0 }
}

// Only this transition owns a mutation. Polls and reconciliation have no POST callback.
export async function submitBackupOnce(submission: Submission, post: () => Promise<BackupStatus | void>) {
  const { expected } = submission
  try {
    const status = await post()
    if (expected.restoreName && (!status || typeof status.Running !== 'boolean' || !matches(expected, status))) {
      throw new Error('恢复响应无效')
    }
    return { accepted: true, state: track(status ? { kind: 'observed', status } : null), status }
  } catch (reason) {
    if (isBackupRejection(reason)) {
      const state: BackupState = { phase: 'rejected', problem: reason.message || '请求被拒绝' }
      return { accepted: false, state }
    }
    const state: Checking = { ...track(expected), notice: '请求结果未确认，正在核对服务器状态…' }
    return { accepted: false, state }
  }
}

type Decision = { state: BackupState; refresh?: 'preserve' | 'discard' }
const VERIFY_LIMIT = 5
const RESTART_LIMIT = 20

export function observeBackup(current: Checking, status: BackupStatus, reconcile = false): Decision {
  const { expected, checks } = current
  if (typeof status?.Running !== 'boolean') throw new Error('备份状态无效')
  const empty = !status.Running && status.Operation === null && !status.StartedAt
  if (!empty && (!status.StartedAt || !['backup', 'restore', 'upload'].includes(status.Operation ?? ''))) {
    throw new Error('无法识别备份任务')
  }
  if (expected && !matches(expected, status)) {
    if (expected.kind === 'intent') {
      // An old terminal record cannot identify a POST whose response was lost.
      if (reconcile && !status.Running) {
        return {
          state: { phase: 'idle', notice: '原请求结果仍未确认，已刷新配置并保留草稿。请核对后再保存。' },
          refresh: 'preserve',
        }
      }
      if (reconcile || checks + 1 >= VERIFY_LIMIT) {
        return { state: {
          phase: 'unresolved', expected, canReconcile: !status.Running,
          problem: status.Running ? '另一操作正在运行，请稍后重新检查。'
            : '服务器当前空闲，原请求结果未确认。核对并刷新配置将保留草稿，不会重新提交请求。',
        } }
      }
      return { state: {
        phase: 'tracking', expected, checks: checks + 1,
        notice: expected.restoreName ? '尚未找到本次恢复记录，正在继续核对服务器状态…' : '正在核对备份请求状态…',
      } }
    }
    if (status.Running) {
      return { state: { phase: 'unresolved', expected, problem: '另一操作正在运行，原操作结果未知', canReconcile: false } }
    }
    if (expected.status.Operation !== 'restore') {
      return { state: { phase: 'idle', problem: '原操作状态未知，请重新核对服务器状态' } }
    }
    // A confirmed restore loses its in-memory record on server restart.
    const restarted = status.Operation === null
    return {
      state: { phase: 'idle', notice: restarted ? '服务端已无运行记录，已刷新配置。请核对恢复结果。'
        : '原恢复结果未知，已刷新配置并保留草稿。请核对后再保存。' },
      refresh: restarted ? 'discard' : 'preserve',
    }
  }

  const observed: Observed = { kind: 'observed', status }
  if (status.Running) return { state: track(observed) }
  if (!expected || status.Operation !== 'restore') return { state: { phase: 'idle' } }

  const message = status.Message
  if (message === 'Restore completed. Server is restarting') {
    if (checks >= RESTART_LIMIT) {
      return { state: { phase: 'unresolved', expected: observed, canReconcile: false, problem: '仍在等待服务重启，请手动确认' } }
    }
    return { state: {
      phase: 'awaiting_restart', expected: observed, checks: checks + 1, notice: '恢复完成，正在等待服务重启…',
    } }
  }
  if (message === 'Restore completed' || message === 'Restore completed. Restart the server before serving requests') {
    return { state: { phase: 'idle', notice: message }, refresh: 'discard' }
  }
  const problem = (message?.startsWith('Backup operation') ? '恢复失败：' : '恢复结果未确认：')
    + (message || '服务器未返回结果') + '。已刷新配置并保留草稿，请核对后再保存。'
  return { state: { phase: 'idle', problem }, refresh: 'preserve' }
}
