import { useCallback, useEffect, useRef, useState } from 'react'
import type { CoverGeneratorApiAdapter } from '../../api'
import { buildPreviewPayload, resolveCoverPreviewDebounceMs, validateHexColor, type CoverDraft } from '../../pages/coverGeneratorLogic'

type Preview = { draft: CoverDraft; seed: number }

export function useCoverPreview(api: CoverGeneratorApiAdapter, draft: CoverDraft | null, seed: number) {
  const [previewUrl, setPreviewUrl] = useState<string | null>(null)
  const [previewing, setPreviewing] = useState(false)
  const [previewError, setPreviewError] = useState('')
  const url = useRef<string | null>(null)
  const request = useRef<AbortController | null>(null)
  const lastRendered = useRef<Preview | null>(null)
  const observed = useRef<Preview | null>(null)
  const timer = useRef<number | undefined>(undefined)

  const run = useCallback(async (next: Preview) => {
    window.clearTimeout(timer.current)
    request.current?.abort()
    const controller = new AbortController()
    request.current = controller
    setPreviewing(true)
    setPreviewError('')
    try {
      const blob = await api.previewCover(buildPreviewPayload(next.draft, next.seed), controller.signal)
      if (controller.signal.aborted) return
      const nextUrl = URL.createObjectURL(blob)
      if (url.current) URL.revokeObjectURL(url.current)
      url.current = nextUrl
      lastRendered.current = next
      setPreviewUrl(nextUrl)
    } catch (err) {
      if (!controller.signal.aborted) setPreviewError(err instanceof Error ? err.message : '渲染封面预览失败')
    } finally {
      if (!controller.signal.aborted) setPreviewing(false)
    }
  }, [api])

  useEffect(() => () => {
    window.clearTimeout(timer.current)
    request.current?.abort()
    if (url.current) URL.revokeObjectURL(url.current)
    url.current = null
    lastRendered.current = null
    observed.current = null
  }, [])

  useEffect(() => {
    window.clearTimeout(timer.current)
    request.current?.abort()
    setPreviewing(false)
    setPreviewError('')
    if (!draft) return
    const next = { draft, seed }
    const delay = resolveCoverPreviewDebounceMs(lastRendered.current, observed.current, next)
    observed.current = next
    if (delay === null) return
    if (delay === 0) void run(next)
    else timer.current = window.setTimeout(() => void run(next), delay)
  }, [draft, seed, run])

  function handleRetryPreview() {
    if (!draft || (draft.colorMode === 'custom' && !validateHexColor(draft.bgColor).ok)) return
    void run({ draft, seed })
  }

  return { previewUrl, previewing, previewError, handleRetryPreview }
}
