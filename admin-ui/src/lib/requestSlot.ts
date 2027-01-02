export interface RequestToken {
  readonly revision: number
  readonly signal: AbortSignal
  isCurrent(): boolean
}

export interface RequestSlot {
  begin(): RequestToken
  invalidate(): number
  current(): number
  isCurrent(revision: number): boolean
  dispose(): void
}

/**
 * Tracks a monotonically increasing request revision alongside an active AbortController.
 * Starting a new request or invalidating the slot aborts the previous in-flight request
 * and marks all earlier revisions stale so out-of-order responses are discarded.
 */
export function createRequestSlot(): RequestSlot {
  let revision = 0
  let active: AbortController | null = null

  function abortActive() {
    if (!active) return
    const controller = active
    active = null
    controller.abort()
  }

  function invalidate(): number {
    abortActive()
    revision += 1
    return revision
  }

  function begin(): RequestToken {
    abortActive()
    const nextRevision = ++revision
    const controller = new AbortController()
    active = controller
    return {
      revision: nextRevision,
      signal: controller.signal,
      isCurrent: () => revision === nextRevision && !controller.signal.aborted,
    }
  }

  return {
    begin,
    invalidate,
    current: () => revision,
    isCurrent: (target: number) => revision === target,
    dispose: () => {
      invalidate()
    },
  }
}
