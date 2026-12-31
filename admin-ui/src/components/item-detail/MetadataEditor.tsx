import { useCallback, useLayoutEffect, useRef, useState } from 'react'
import { api, type ImageEntry, type ItemMetadataUpdate } from '../../api'
import { invalidateViewCache } from '../../lib/viewCache'
import { useFeedback } from '../Feedback'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Field, Input, Textarea } from '../ui/input'
import { AlertBanner, LoadingState } from '../ui/primitives'
import { SwitchRow } from '../ui/switch'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../ui/tabs'
import ItemImageManager from './ItemImageManager'
import { metadataChanges, metadataForm, type MetadataForm } from './metadataForm'

export default function MetadataEditor({
  itemId,
  onClose,
  onSaved,
}: {
  itemId: string
  onClose: () => void
  onSaved: () => void
}) {
  const { toast } = useFeedback()
  const [original, setOriginal] = useState<MetadataForm | null>(null)
  const [item, setItem] = useState<MetadataForm | null>(null)
  const [saving, setSaving] = useState(false)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [initialImages, setInitialImages] = useState<ImageEntry[]>([])
  const [imageBusy, setImageBusy] = useState(false)
  const [tab, setTab] = useState('metadata')
  const tabBodyRef = useRef<HTMLDivElement>(null)

  const busy = saving || imageBusy
  const mounted = useRef(false)
  const loadSeq = useRef(0)

  const load = useCallback(async (signal: AbortSignal) => {
    const seq = ++loadSeq.current
    setLoading(true)
    setError('')
    try {
      const [detail, localImages] = await Promise.all([
        api.getItem(
          itemId,
          'OriginalTitle,SortName,Overview,ProviderIds,Genres,Tags,LockedFields,LockData,CommunityRating,OfficialRating,ProductionYear,Taglines',
          signal,
        ),
        api.getItemImages(itemId, signal),
      ])
      if (!mounted.current || seq !== loadSeq.current) return
      const form = metadataForm(detail)
      setOriginal(form)
      setItem(form)
      setInitialImages(localImages)
    } catch (err) {
      if (mounted.current && seq === loadSeq.current) setError(err instanceof Error ? err.message : '读取失败')
    } finally {
      if (mounted.current && seq === loadSeq.current) setLoading(false)
    }
  }, [itemId])

  useLayoutEffect(() => {
    mounted.current = true
    const controller = new AbortController()
    void load(controller.signal)
    return () => {
      mounted.current = false
      loadSeq.current++
      controller.abort()
    }
  }, [load])

  async function save() {
    if (!mounted.current || !item || !original || busy) return
    let payload: ItemMetadataUpdate
    try {
      payload = metadataChanges(original, item)
    } catch (err) {
      setError(err instanceof Error ? err.message : '保存失败')
      return
    }
    if (!Object.keys(payload).length) return
    setSaving(true)
    setError('')
    try {
      await api.updateItemMetadata(itemId, payload)
      invalidateViewCache(['page:media:', 'page:home', 'page:collections', 'page:metadata:'])
      if (!mounted.current) return
      setOriginal(item)
      toast.success('元数据已保存')
      onSaved()
    } catch (err) {
      if (mounted.current) setError(err instanceof Error ? err.message : '保存失败')
    } finally {
      if (mounted.current) setSaving(false)
    }
  }

  function update<K extends keyof MetadataForm>(key: K, value: MetadataForm[K]) {
    setItem(current => current && { ...current, [key]: value })
  }

  return (
    <Dialog open onOpenChange={open => { if (!open && !busy) onClose() }}>
      <DialogContent closeDisabled={busy} className="w-[min(860px,calc(100vw-32px))] h-[min(740px,88vh)] p-0 flex flex-col overflow-hidden">
        <div className="px-6 pt-5 pb-3 border-b border-line shrink-0">
          <DialogHeader className="mb-0">
            <DialogTitle>{item?.Name || '编辑元数据'}</DialogTitle>
          </DialogHeader>
        </div>

        {loading ? (
          <LoadingState />
        ) : !item ? (
          <div className="p-6">
            <AlertBanner tone="error">{error || '媒体不存在'}</AlertBanner>
            <DialogFooter>
              <Button variant="ghost" disabled={busy} onClick={onClose}>关闭</Button>
            </DialogFooter>
          </div>
        ) : (
          <Tabs
            value={tab}
            onValueChange={next => {
              if (busy) return
              setTab(next)
              if (tabBodyRef.current) tabBodyRef.current.scrollTop = 0
            }}
            className="flex min-h-0 flex-1 flex-col"
          >
            <div className="px-6 border-b border-line shrink-0 bg-surface">
              <TabsList className="border-b-0">
                <TabsTrigger disabled={busy} value="metadata">元数据</TabsTrigger>
                <TabsTrigger disabled={busy} value="images">图片</TabsTrigger>
              </TabsList>
            </div>

            <div ref={tabBodyRef} className="flex-1 overflow-y-auto px-6 py-5">
              {error && <AlertBanner tone="error">{error}</AlertBanner>}

              <TabsContent value="metadata" className="space-y-4">
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                  <Field label="标题">
                    <Input value={item.Name || ''} onChange={e => update('Name', e.target.value)} />
                  </Field>
                  <Field label="原始标题">
                    <Input value={item.OriginalTitle} onChange={e => update('OriginalTitle', e.target.value)} />
                  </Field>
                  <Field label="排序标题">
                    <Input value={item.SortName} onChange={e => update('SortName', e.target.value)} />
                  </Field>
                  <Field label="年份">
                    <Input
                      type="number"
                      value={item.ProductionYear ?? ''}
                      onChange={e => update('ProductionYear', e.target.value ? Number(e.target.value) : null)}
                    />
                  </Field>
                  <Field label="评分">
                    <Input
                      type="number"
                      step="0.1"
                      value={item.CommunityRating ?? ''}
                      onChange={e => update('CommunityRating', e.target.value ? Number(e.target.value) : null)}
                    />
                  </Field>
                  <Field label="分级">
                    <Input value={item.OfficialRating || ''} onChange={e => update('OfficialRating', e.target.value)} />
                  </Field>
                </div>

                <Field label="标语">
                  <Input value={item.Tagline} onChange={e => update('Tagline', e.target.value)} />
                </Field>

                <Field label="简介">
                  <Textarea value={item.Overview || ''} onChange={e => update('Overview', e.target.value)} />
                </Field>

                <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                  <Field label="类型（逗号分隔）">
                    <Input value={item.genresText} onChange={e => update('genresText', e.target.value)} />
                  </Field>
                  <Field label="标签（逗号分隔）">
                    <Input value={item.tagsText} onChange={e => update('tagsText', e.target.value)} />
                  </Field>
                </div>

                <Field label="Provider IDs (JSON)">
                  <Textarea
                    className="font-mono text-xs min-h-[88px]"
                    value={item.providerIdsText}
                    onChange={e => {
                      update('providerIdsText', e.target.value)
                      if (error) setError('')
                    }}
                  />
                </Field>

                <div className="rounded-xl border border-line bg-canvas/40 px-4 py-1">
                  <SwitchRow
                    label="锁定元数据"
                    hint="阻止后续自动刷新或重新刮削覆盖当前字段"
                    checked={item.locked}
                    onCheckedChange={locked => update('locked', locked)}
                  />
                </div>
              </TabsContent>

              <ItemImageManager
                itemId={itemId}
                initialImages={initialImages}
                busy={busy}
                setImageBusy={setImageBusy}
                onSaved={onSaved}
              />
            </div>

            <div className="flex items-center justify-end gap-2 border-t border-line bg-surface px-6 py-3.5 shrink-0">
              <Button variant="ghost" disabled={busy} onClick={onClose}>关闭</Button>
              {tab === 'metadata' && (
                <Button variant="primary" disabled={busy || item === original} onClick={() => void save()}>
                  {saving ? '保存中...' : '保存'}
                </Button>
              )}
            </div>
          </Tabs>
        )}
      </DialogContent>
    </Dialog>
  )
}
