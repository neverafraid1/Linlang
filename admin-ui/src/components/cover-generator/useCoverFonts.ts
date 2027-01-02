import { invalidateCoverTargetCaches } from '../../lib/viewCache'
import { api, type CoverFontInfoDto, type CoverGeneratorConfigResponse } from '../../api'
import { useRef, useState, type Dispatch, type SetStateAction } from 'react'
import type { RequestSlot } from '../../lib/requestSlot'
import { useRequestSlot } from '../../lib/useRequestSlot'
import { validateFontFile } from '../../pages/coverGeneratorLogic'
import { useFeedback } from '../Feedback'

interface FontActions {
  disabled: boolean
  configSlot: RequestSlot
  onBeforeMutate?: () => void
  setConfig: Dispatch<SetStateAction<CoverGeneratorConfigResponse | null>>
  onUploaded: (font: CoverFontInfoDto) => void
  onDeleted: (id: string, config: CoverGeneratorConfigResponse) => void
}

export function useCoverFonts({
  disabled,
  configSlot,
  onBeforeMutate,
  setConfig,
  onUploaded,
  onDeleted,
}: FontActions) {
  const { toast, confirm } = useFeedback()
  const fontSlot = useRequestSlot()
  const [uploadingFont, setUploadingFont] = useState(false)
  const [deletingFontId, setDeletingFontId] = useState<string | null>(null)
  const disabledRef = useRef(disabled)
  disabledRef.current = disabled
  const [fontError, setFontError] = useState('')

  async function handleUploadFont(file: File) {
    if (disabled || uploadingFont || deletingFontId !== null) return
    const validation = validateFontFile(file)
    if (!validation.ok) {
      setFontError(validation.error)
      return
    }
    const req = fontSlot.begin()
    onBeforeMutate?.()
    configSlot.invalidate()
    setFontError('')
    setUploadingFont(true)
    try {
      const uploaded = await api.coverGenerator.uploadFont(file)
      invalidateCoverTargetCaches()
      if (!req.isCurrent()) return
      setConfig(current =>
        current
          ? {
              ...current,
              Fonts: [...current.Fonts.filter(item => item.Id !== uploaded.Id), uploaded],
            }
          : current,
      )
      onUploaded(uploaded)
      toast.success(`已上传自定义字体「${uploaded.Name}」`)
    } catch (err) {
      if (!req.isCurrent()) return
      setFontError(err instanceof Error ? err.message : '字体上传失败')
    } finally {
      if (req.isCurrent()) {
        setUploadingFont(false)
      }
    }
  }

  async function handleDeleteFont(font: CoverFontInfoDto) {
    if (disabled || uploadingFont || deletingFontId !== null) return
    const req = fontSlot.begin()
    setDeletingFontId(font.Id)
    let deleted = false
    let refreshReq: ReturnType<RequestSlot['begin']> | null = null
    try {
      const ok = await confirm({
        title: `删除自定义字体「${font.Name}」`,
        description: '删除后，正在使用该字体的配置将自动回退到默认字体。',
        confirmLabel: '删除字体',
        danger: true,
      })
      if (!ok || !req.isCurrent() || disabledRef.current) return
      onBeforeMutate?.()
      configSlot.invalidate()
      setFontError('')
      await api.coverGenerator.deleteFont(font.Id)
      deleted = true
      invalidateCoverTargetCaches()
      if (!req.isCurrent()) return
      refreshReq = configSlot.begin()
      const refreshed = await api.coverGenerator.getConfig(refreshReq.signal)
      if (!req.isCurrent() || !refreshReq.isCurrent()) return
      setConfig(refreshed)
      onDeleted(font.Id, refreshed)
      toast.success(`已删除自定义字体「${font.Name}」`)
    } catch (err) {
      if (!req.isCurrent()) return
      if (deleted) {
        if (refreshReq && !refreshReq.isCurrent()) return
        setConfig(null)
        toast.error('字体已删除，但配置刷新失败，请重新加载')
      } else setFontError(err instanceof Error ? err.message : '删除字体失败')
    } finally {
      if (req.isCurrent()) {
        setDeletingFontId(null)
      }
    }
  }

  return {
    uploading: uploadingFont,
    deletingFontId,
    uploadError: fontError,
    onUploadFont: handleUploadFont,
    onDeleteFont: handleDeleteFont,
  }
}
