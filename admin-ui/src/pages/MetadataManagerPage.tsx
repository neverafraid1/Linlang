import { useLibraries } from '../lib/useLibraries'
import { type ChangeEvent, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { FolderPlus, ImagePlus, Lock, LockOpen, PenLine, Search, Trash2, Upload } from 'lucide-react'
import {
  api, captureSession, remoteImageUrl, type BaseItem, type ItemMetadataUpdate,
  type MetadataIssueFilter, type MetadataIssueItem, type MetadataIssuePage,
  type ImageEntry, type RemoteImage,
} from '../api'
import { issueFilters, scrapeBadge } from './metadataIssues'
import ItemDetailModal from '../components/ItemDetailModal'
import { selectedRows } from './metadataSelection'
import ItemThumbnail from '../components/ItemThumbnail'
import SafeImage from '../components/SafeImage'
import { mapSettledWithConcurrency } from '../concurrency'
import { ApiError, transient } from '../lib/httpError'
import { useFeedback } from '../components/Feedback'
import { Button, RefreshButton } from '../components/ui/button'
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '../components/ui/dialog'
import { Field, Input, Textarea } from '../components/ui/input'
import { AlertBanner, Badge, Card, EmptyState, LoadingState, PageHeader, Pagination } from '../components/ui/primitives'
import { Select } from '../components/ui/select'
import { SwitchRow } from '../components/ui/switch'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../components/ui/tabs'
import { itemImageUrl } from '../lib/format'
import { getCachedView, invalidateViewCache, setCachedView } from '../lib/viewCache'
import { cn } from '../lib/utils'

const METADATA_CACHE_KEY = 'page:metadata:default'

const VIDEO_TYPES = [
  { value: '', label: '全部类型' },
  { value: 'Movie', label: '电影' },
  { value: 'Series', label: '剧集' },
  { value: 'Season', label: '季' },
  { value: 'Episode', label: '单集' },
]

const VIDEO_TYPE_LABELS: Record<string, string> = {
  Movie: '电影',
  Series: '剧集',
  Season: '季',
  Episode: '单集',
}

const PAGE_SIZE = 100

function splitList(value: string) {
  return value.split(',').map(part => part.trim()).filter(Boolean)
}

function joinNames(value: unknown): string {
  if (!Array.isArray(value)) return ''
  return value
    .map(entry => (typeof entry === 'string' ? entry : String((entry as { Name?: string }).Name || '')))
    .filter(Boolean)
    .join(', ')
}

function imageTypeLabel(type: string) {
  return ({ Primary: '主图', Backdrop: '背景图', Thumb: '缩略图', Logo: 'Logo', Banner: '横幅', Disc: '光盘图' } as Record<string, string>)[type] || type
}

function itemIsLocked(item: Pick<BaseItem, 'LockData' | 'LockedFields'>) {
  return item.LockData === true || Boolean(item.LockedFields?.length)
}

function metadataForm(item: BaseItem) {
  return {
    Name: item.Name,
    OriginalTitle: item.OriginalTitle ?? '',
    SortName: item.SortName ?? '',
    ProductionYear: item.ProductionYear ?? null,
    CommunityRating: item.CommunityRating ?? null,
    OfficialRating: item.OfficialRating ?? '',
    Tagline: item.Tagline ?? item.TagLine ?? item.Taglines?.[0] ?? '',
    Overview: item.Overview ?? '',
    genresText: joinNames(item.Genres),
    tagsText: joinNames(item.Tags),
    providerIdsText: JSON.stringify(item.ProviderIds ?? {}, null, 2),
    locked: itemIsLocked(item),
  }
}

type MetadataForm = ReturnType<typeof metadataForm>

function ItemEditor({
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
  const [images, setImages] = useState<ImageEntry[]>([])
  const [remoteImages, setRemoteImages] = useState<RemoteImage[]>([])
  const [imageType, setImageType] = useState('Primary')
  const [imageBusy, setImageBusy] = useState(false)
  const [imgNonce, setImgNonce] = useState(() => Date.now())
  const [tab, setTab] = useState('metadata')
  const tabBodyRef = useRef<HTMLDivElement>(null)

  const busy = saving || imageBusy
  const mounted = useRef(false)
  const loadSeq = useRef(0)
  const imageSeq = useRef(0)
  const imageRead = useRef<AbortController | null>(null)
  const [imagePage, setImagePage] = useState(0)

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
      setImages(localImages)
      setRemoteImages([])
      setImgNonce(Date.now())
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
      imageSeq.current++
      controller.abort()
      imageRead.current?.abort()
    }
  }, [load])

  async function save() {
    if (!mounted.current || !item || !original || busy) return
    const payload: ItemMetadataUpdate = {}
    if (item.Name !== original.Name) payload.Name = item.Name
    if (item.OriginalTitle !== original.OriginalTitle) payload.OriginalTitle = item.OriginalTitle
    if (item.SortName !== original.SortName) payload.SortName = item.SortName
    if (item.ProductionYear !== original.ProductionYear) payload.ProductionYear = item.ProductionYear
    if (item.CommunityRating !== original.CommunityRating) payload.CommunityRating = item.CommunityRating
    if (item.OfficialRating !== original.OfficialRating) payload.OfficialRating = item.OfficialRating
    if (item.Tagline !== original.Tagline) {
      payload.Tagline = item.Tagline
      payload.Taglines = item.Tagline ? [item.Tagline] : []
    }
    if (item.Overview !== original.Overview) payload.Overview = item.Overview
    if (item.genresText !== original.genresText) payload.Genres = splitList(item.genresText)
    if (item.tagsText !== original.tagsText) payload.Tags = splitList(item.tagsText)
    if (item.providerIdsText !== original.providerIdsText) {
      try {
        const parsed: unknown = JSON.parse(item.providerIdsText.trim() || '{}')
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)
          || Object.values(parsed).some(value => typeof value !== 'string')) {
          setError('Provider IDs 必须是值为字符串的 JSON 对象')
          return
        }
        payload.ProviderIds = parsed as Record<string, string>
      } catch {
        setError('Provider IDs 必须是有效的 JSON 对象')
        return
      }
    }
    if (item.locked !== original.locked) {
      payload.LockData = item.locked
      if (!item.locked) payload.LockedFields = []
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

  async function refreshImages() {
    if (!mounted.current || busy) return
    const seq = ++imageSeq.current
    const controller = new AbortController()
    imageRead.current = controller
    setImageBusy(true)
    try {
      const result = await api.getRemoteImages(itemId, imageType, controller.signal)
      if (!mounted.current || seq !== imageSeq.current) return
      setImagePage(0)
      setRemoteImages(result.Images || [])
      if (!result.Images?.length) toast.info('未找到远程图片')
    } catch (err) {
      if (mounted.current && seq === imageSeq.current) toast.exception(err, '读取远程图片失败')
    } finally {
      if (mounted.current && seq === imageSeq.current) setImageBusy(false)
    }
  }

  async function changeImage(action: () => Promise<void>, success: string) {
    if (!mounted.current || busy) return
    const seq = ++imageSeq.current
    let committed = false
    setImageBusy(true)
    try {
      await action()
      committed = true
      invalidateViewCache(['page:media:', 'page:home', 'page:collections', 'page:metadata:'])
      if (!mounted.current || seq !== imageSeq.current) return
      setImgNonce(Date.now())
      onSaved()
      const controller = new AbortController()
      imageRead.current = controller
      const refreshed = await api.getItemImages(itemId, controller.signal)
      if (!mounted.current || seq !== imageSeq.current) return
      setImages(refreshed)
      toast.success(success)
    } catch (err) {
      if (!mounted.current || seq !== imageSeq.current) return
      if (committed) {
        setImages([])
        toast.error(success + '，但图片列表刷新失败，请重新打开编辑器')
      } else toast.exception(err, '更新图片失败')
    } finally {
      if (mounted.current && seq === imageSeq.current) setImageBusy(false)
    }
  }

  function uploadImage(event: ChangeEvent<HTMLInputElement>) {
    const file = event.target.files?.[0]
    event.target.value = ''
    if (file) void changeImage(() => api.uploadItemImage(itemId, imageType, file), '图片已上传')
  }

  function deleteImage(entry: ImageEntry) {
    return changeImage(() => api.deleteItemImage(itemId, entry.ImageType, entry.ImageIndex), '图片已删除')
  }

  function applyRemote(image: RemoteImage) {
    return changeImage(
      () => api.downloadRemoteImage(itemId, image.Url, image.Type || imageType, image.ProviderName),
      '图片已应用',
    )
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

              <TabsContent value="images" className="space-y-4">
                <div className="flex flex-wrap items-center gap-2">
                  <div className="w-36">
                    <Select
                      value={imageType}
                      onValueChange={nextType => {
                        if (busy) return
                        imageSeq.current++
                        setImageType(nextType)
                        setRemoteImages([])
                      }}
                      disabled={busy}
                      options={['Primary', 'Backdrop', 'Thumb', 'Logo', 'Banner'].map(type => ({
                        value: type,
                        label: imageTypeLabel(type),
                      }))}
                    />
                  </div>
                  <label
                    className={cn(
                      'inline-flex h-9 items-center gap-1.5 rounded-lg border border-line-strong bg-subtle px-3 text-xs font-medium text-ink cursor-pointer hover:bg-muted-bg',
                      busy && 'opacity-50 pointer-events-none',
                    )}
                  >
                    <Upload className="h-3.5 w-3.5" />
                    上传图片
                    <input type="file" accept="image/*" hidden disabled={busy} onChange={uploadImage} />
                  </label>
                  <Button variant="secondary" size="sm" disabled={busy} onClick={() => void refreshImages()}>
                    <Search className="h-3.5 w-3.5" />
                    远程图片
                  </Button>
                </div>

                <div className="grid grid-cols-2 sm:grid-cols-4 md:grid-cols-5 gap-3">
                  {images
                    .filter(entry => entry.ImageType === imageType)
                    .map(entry => (
                      <div key={`${entry.ImageType}-${entry.ImageIndex}`} className="rounded-xl border border-line bg-canvas/40 p-2 space-y-2">
                        <SafeImage
                          src={itemImageUrl(itemId, entry.ImageType, {
                            index: entry.ImageIndex ?? 0,
                            tag: String(imgNonce),
                          })}
                          alt={imageTypeLabel(entry.ImageType)}
                          className="h-40 w-full rounded-lg object-cover"
                          fallback={<div className="h-40 w-full rounded-lg bg-subtle" />}
                        />
                        <Button variant="danger-subtle" size="sm" className="w-full" disabled={busy} onClick={() => void deleteImage(entry)}>
                          <Trash2 className="h-3.5 w-3.5" />
                          删除
                        </Button>
                      </div>
                    ))}
                  {remoteImages.slice(imagePage * 4, imagePage * 4 + 4).map(image => (
                    <div key={image.Url} className="rounded-xl border border-line bg-canvas/40 p-2 space-y-2">
                      <SafeImage
                        loading="lazy"
                        src={remoteImageUrl(image.ThumbnailUrl || image.Url)}
                        alt={imageTypeLabel(image.Type)}
                        className="h-40 w-full rounded-lg object-cover"
                        fallback={<div className="h-40 w-full rounded-lg bg-subtle" />}
                      />
                      <Button variant="secondary" size="sm" className="w-full" disabled={busy} onClick={() => void applyRemote(image)}>
                        <ImagePlus className="h-3.5 w-3.5" />
                        使用
                      </Button>
                    </div>
                  ))}
                </div>
                <Pagination page={imagePage} totalPages={Math.ceil(remoteImages.length / 4)} onChange={setImagePage} disabled={busy} />
              </TabsContent>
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

function ScrapeStatus({ item }: { item: MetadataIssueItem }) {
  const badge = scrapeBadge(item)
  const locked = itemIsLocked(item)
  return (
    <div className="min-w-24 max-w-64 space-y-1">
      <div className="flex flex-wrap gap-1">
        {badge && <Badge tone={badge.tone}>{badge.label}</Badge>}
        {locked && <Badge tone="warning"><Lock className="h-3 w-3" />已锁定</Badge>}
        {!locked && !badge && <span className="text-xs text-ink-faint">可更新</span>}
      </div>
      {badge?.detail && (
        <div title={badge.detail} className="line-clamp-3 text-xs text-ink-muted [overflow-wrap:anywhere]">{badge.detail}</div>
      )}
    </div>
  )
}

type BatchFailure = { row: MetadataIssueItem; outcome: 'permanent' | 'retryable' | 'unknown' }

export default function MetadataManagerPage() {
  const { toast, prompt, confirm } = useFeedback()
  const cachedList = getCachedView<MetadataIssuePage>(METADATA_CACHE_KEY)
  const { items: libraries, error: libraryError } = useLibraries()
  const [libraryId, setLibraryId] = useState('')
  const [itemType, setItemType] = useState('')
  const [search, setSearch] = useState('')
  const [genre, setGenre] = useState('')
  const [studio, setStudio] = useState('')
  const [issueFilter, setIssueFilter] = useState<MetadataIssueFilter>('all')
  const [identifying, setIdentifying] = useState<MetadataIssueItem | null>(null)
  const [list, setList] = useState<MetadataIssuePage>(() => cachedList ?? {
    Items: [], TotalRecordCount: 0, PendingQueueCount: 0, FailedCount: 0, NoMatchCount: 0,
  })
  const { Items: items, TotalRecordCount: total } = list
  const currentIssue = identifying && items.find(row => row.Id === identifying.Id)
  const [page, setPage] = useState(0)
  const [selected, setSelected] = useState<Set<string>>(new Set())
  const [editingId, setEditingId] = useState<string | null>(null)
  const [loading, setLoading] = useState(!cachedList)
  const [hasLoaded, setHasLoaded] = useState(Boolean(cachedList))
  const [busy, setBusy] = useState('')
  const [error, setError] = useState('')
  const loadRequest = useRef(0)
  const listRead = useRef<AbortController | null>(null)
  const [bulkResult, setBulkResult] = useState<{ message: string; retry?: () => void } | null>(null)
  const filterKey = JSON.stringify([libraryId, itemType, issueFilter, search, genre, studio, page])
  const activeFilterKeyRef = useRef<string | null>(null)
  const [loadedFilterKey, setLoadedFilterKey] = useState(cachedList ? filterKey : null)
  const rowsCurrent = loadedFilterKey === filterKey

  // Invalidate the previous read before the new filter's debounce starts.
  useLayoutEffect(() => {
    activeFilterKeyRef.current = filterKey
    return () => {
      activeFilterKeyRef.current = null
      loadRequest.current++
      listRead.current?.abort()
    }
  }, [filterKey])

  const load = useCallback(async () => {
    if (activeFilterKeyRef.current !== filterKey) return
    const requestId = ++loadRequest.current
    listRead.current?.abort()
    const controller = new AbortController()
    listRead.current = controller
    setLoading(true)
    setError('')
    try {
      const result = await api.getMetadataIssues({
        LibraryId: libraryId || undefined,
        ItemType: itemType || undefined,
        IssueFilter: issueFilter,
        SearchTerm: search || undefined,
        Genres: genre || undefined,
        Studios: studio || undefined,
        StartIndex: page * PAGE_SIZE,
        Limit: PAGE_SIZE,
      }, controller.signal)
      if (requestId === loadRequest.current) {
        if (page > 0 && !result.Items.length) {
          setPage(Math.max(0, Math.ceil(result.TotalRecordCount / PAGE_SIZE) - 1))
          return
        }
        setLoadedFilterKey(filterKey)
        setSelected(current => new Set(selectedRows(result.Items, current).map(item => item.Id)))
        setList(result)
        setHasLoaded(true)
        if (issueFilter === 'all' && !libraryId && !itemType && !search && !genre && !studio && page === 0) {
          setCachedView(METADATA_CACHE_KEY, result)
        }
      }
    } catch (err) {
      if (requestId === loadRequest.current) setError(err instanceof Error ? err.message : '读取失败')
    } finally {
      if (requestId === loadRequest.current) setLoading(false)
    }
  }, [libraryId, itemType, issueFilter, search, genre, studio, page, filterKey])

  // Batch ownership is independent of the currently displayed query.
  const latestLoad = useRef(load)
  useLayoutEffect(() => { latestLoad.current = load }, [load])

  function updateFilter<T>(setter: (value: T) => void) {
    return (value: T) => {
      setter(value)
      setPage(0)
      setSelected(new Set())
    }
  }

  useEffect(() => { setSelected(new Set()) }, [page])

  useEffect(() => {
    const delay = search || genre || studio ? 180 : 0
    if (delay === 0) {
      void load()
      return
    }
    const timer = window.setTimeout(() => { void load() }, delay)
    return () => window.clearTimeout(timer)
  }, [load, search, genre, studio])

  useEffect(() => {
    if (!rowsCurrent || loading || error || !list.PendingQueueCount || identifying || editingId) return
    const tick = () => {
      if (typeof document !== 'undefined' && document.visibilityState === 'hidden') return
      void load()
    }
    const timer = window.setInterval(tick, 15_000)
    const onVisibilityChange = () => {
      if (typeof document !== 'undefined' && document.visibilityState === 'visible') {
        void load()
      }
    }
    if (typeof document !== 'undefined') {
      document.addEventListener('visibilitychange', onVisibilityChange)
    }
    return () => {
      window.clearInterval(timer)
      if (typeof document !== 'undefined') {
        document.removeEventListener('visibilitychange', onVisibilityChange)
      }
    }
  }, [list, rowsCurrent, loading, error, identifying, editingId, load])

  async function retryIssues(filter: 'failed' | 'no_match') {
    const scope = libraries.find(l => l.Id === libraryId)?.Name || '全部媒体库'
    const label = filter === 'failed' ? '刮削失败' : '无结果'
    const count = filter === 'failed' ? list.FailedCount : list.NoMatchCount
    const accepted = await confirm({
      title: '重新刮削',
      description: `将重试「${scope}」中全部 ${count} 个${label}的项目，不受当前搜索条件限制。已锁定的项目将跳过。`,
      confirmLabel: '重试',
    })
    if (!accepted || activeFilterKeyRef.current !== filterKey) return
    setBusy('retry')
    try {
      const result = await api.retryFailedMetadata({ LibraryId: libraryId || undefined, IssueFilter: filter })
      toast.success(`已提交 ${result.EnqueuedCount} 项重试`)
      invalidateViewCache(['page:metadata:'])
      void latestLoad.current()
    } catch (err) {
      toast.exception(err, '提交重试失败')
    } finally {
      setBusy('')
    }
  }

  const selectedItems = useMemo(
    () => rowsCurrent ? selectedRows(items, selected) : [],
    [rowsCurrent, items, selected],
  )
  const refreshable = selectedItems.filter(item => item.ScrapeStatus !== 'needs_confirmation')
  const skipped = selectedItems.length - refreshable.length

  function toggle(id: string) {
    setSelected(current => {
      const next = new Set(current)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      return next
    })
  }

  async function runBatch(
    rows: MetadataIssueItem[],
    kind: 'refresh' | 'lock',
    action: (item: MetadataIssueItem) => Promise<unknown>,
    previous?: Map<string, BatchFailure>,
    sameSession = captureSession(),
  ) {
    if (!rows.length || !activeFilterKeyRef.current) return
    setBusy(kind)
    if (!previous) setBulkResult(null)
    try {
      const results = await mapSettledWithConcurrency(rows, kind === 'refresh' ? 4 : 8, action, sameSession)
      if (!sameSession()) {
        setSelected(new Set())
        setBulkResult({ message: '登录身份已变更，已停止批量操作。请核对已提交的项目。' })
        return
      }
      const unresolved = new Map(previous)
      let count = 0
      let reconcile = false
      results.forEach((result, index) => {
        const row = rows[index]
        if (result.status === 'fulfilled') {
          count++
          unresolved.delete(row.Id)
          return
        }
        const { reason } = result
        // A lost response cannot tell us whether the server committed the write.
        if (reason instanceof ApiError && reason.status < 500 && reason.status !== 408) {
          unresolved.set(row.Id, { row, outcome: transient(reason) ? 'retryable' : 'permanent' })
        } else {
          reconcile = true
          unresolved.set(row.Id, { row, outcome: 'unknown' })
        }
      })
      if (count || reconcile) {
        invalidateViewCache(['page:media:', 'page:home', 'page:collections', 'page:metadata:'])
        if (activeFilterKeyRef.current) void latestLoad.current()
      }
      if (!activeFilterKeyRef.current) return
      if (!previous && activeFilterKeyRef.current === filterKey) setSelected(new Set())
      const summary = kind === 'refresh' ? `已提交 ${count} 项刷新请求` : `已更新 ${count} 项锁定状态`
      if (!unresolved.size) {
        setBulkResult(null)
        toast.info(summary)
        return
      }
      const failures = [...unresolved.values()]
      const failed = failures.filter(item => item.outcome !== 'unknown').map(item => item.row.Id)
      const unknown = failures.filter(item => item.outcome === 'unknown').map(item => item.row.Id)
      const retry = failures.filter(item => item.outcome === 'retryable').map(item => item.row)
      setBulkResult({
        message: [summary, failed.length && '失败编号：' + failed.join('、'),
          unknown.length && '结果未确认，请核对：' + unknown.join('、')].filter(Boolean).join('。'),
        retry: retry.length ? () => void runBatch(retry, kind, action, unresolved, sameSession) : undefined,
      })
    } finally {
      if (activeFilterKeyRef.current !== null) setBusy('')
    }
  }

  function bulkRefresh(replaceAll: boolean) {
    return runBatch(refreshable, 'refresh', item =>
      api.refreshItemMetadata(item.Id, replaceAll, item.Type === 'Series' || item.Type === 'Season'))
  }

  function bulkLock(locked: boolean) {
    return runBatch(selectedItems, 'lock', item =>
      api.updateItemMetadata(item.Id, { LockData: locked, ...(locked ? {} : { LockedFields: [] }) }))
  }

  async function makeCollection() {
    if (!selectedItems.length) return
    const name = await prompt({
      title: '创建合集',
      label: '合集名称',
      confirmLabel: '创建',
    })
    if (!name || activeFilterKeyRef.current !== filterKey) return
    setBusy('collection')
    try {
      await api.createCollection(name, selectedItems.map(item => item.Id))
      invalidateViewCache(['page:collections', 'page:media:'])
      toast.success('合集已创建')
      if (activeFilterKeyRef.current === filterKey) setSelected(new Set())
    } catch (err) {
      toast.exception(err, '创建失败')
    } finally {
      setBusy('')
    }
  }

  return (
    <div>
      <PageHeader
        title="元数据"
        count={total}
        actions={
          <div className="flex flex-wrap items-center gap-2">
            {rowsCurrent && list.PendingQueueCount > 0 && <Badge tone="accent">待刮削 {list.PendingQueueCount}</Badge>}
            {rowsCurrent && issueFilter !== 'needs_confirmation' && list.FailedCount > 0 && (
              <Button variant="ghost" size="sm" disabled={!!busy || loading} onClick={() => void retryIssues('failed')}>
                重试失败项
              </Button>
            )}
            {rowsCurrent && issueFilter === 'no_match' && list.NoMatchCount > 0 && (
              <Button variant="ghost" size="sm" disabled={!!busy || loading} onClick={() => void retryIssues('no_match')}>
                重试无结果项
              </Button>
            )}
            <RefreshButton spinning={loading} onClick={() => void load()} />
          </div>
        }
      />

      {bulkResult && (
        <AlertBanner tone="error" action={bulkResult.retry && (
          <Button disabled={!!busy || loading} onClick={bulkResult.retry}>重试暂时失败项</Button>
        )}>{bulkResult.message}</AlertBanner>
      )}
      {libraryError && <AlertBanner tone="error">{libraryError}</AlertBanner>}
      {error && <AlertBanner tone="error">{error}</AlertBanner>}

      <Card className="mb-4 p-3.5">
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-2.5">
          <Select
            value={libraryId}
            onValueChange={updateFilter(setLibraryId)}
            options={[{ value: '', label: '全部媒体库' }, ...libraries.map(l => ({ value: l.Id, label: l.Name }))]}
          />
          <Select value={itemType} onValueChange={updateFilter(setItemType)} options={VIDEO_TYPES} />
          <Input value={search} onChange={e => updateFilter(setSearch)(e.target.value)} placeholder="搜索标题" />
          <Input value={genre} onChange={e => updateFilter(setGenre)(e.target.value)} placeholder="类型" />
          <Input value={studio} onChange={e => updateFilter(setStudio)(e.target.value)} placeholder="制片公司" />
        </div>
        <div className="mt-3 flex flex-wrap gap-1.5" role="group" aria-label="元数据问题">
          {issueFilters.map(({ value, label }) => (
            <Button
              key={value}
              variant={issueFilter === value ? 'primary' : 'ghost'}
              size="sm"
              className="rounded-full"
              aria-pressed={issueFilter === value}
              onClick={() => updateFilter<MetadataIssueFilter>(setIssueFilter)(value)}
            >
              {label}
            </Button>
          ))}
        </div>
      </Card>

      {selectedItems.length > 0 && (
        <div className="mb-4 flex flex-wrap items-center justify-between gap-2 rounded-xl border border-accent/25 bg-accent-soft px-4 py-2.5">
          <span className="text-xs font-semibold text-accent tabular-nums">
            已选 {selectedItems.length} 项{skipped > 0 && `，批量刷新将跳过 ${skipped} 项待确认条目`}
          </span>
          <div className="flex flex-wrap items-center gap-1.5">
            <RefreshButton onClick={() => void bulkRefresh(false)} disabled={!!busy || !refreshable.length} />
            <Button variant="secondary" size="sm" disabled={!!busy || !refreshable.length} onClick={() => void bulkRefresh(true)}>
              重新刮削
            </Button>
            <Button variant="secondary" size="sm" disabled={!!busy} onClick={() => void bulkLock(true)}>
              <Lock className="h-3.5 w-3.5" />
              锁定
            </Button>
            <Button variant="secondary" size="sm" disabled={!!busy} onClick={() => void bulkLock(false)}>
              <LockOpen className="h-3.5 w-3.5" />
              解锁
            </Button>
            <Button variant="secondary" size="sm" disabled={!!busy} onClick={() => void makeCollection()}>
              <FolderPlus className="h-3.5 w-3.5" />
              建合集
            </Button>
            <Button variant="ghost" size="sm" onClick={() => setSelected(new Set())}>
              取消选择
            </Button>
          </div>
        </div>
      )}

      <Card className="overflow-hidden">
        {loading && !hasLoaded ? (
          <LoadingState />
        ) : items.length === 0 ? (
          <EmptyState icon={<PenLine className="h-5 w-5" />} title="无匹配媒体" />
        ) : (
          <div className={cn('overflow-x-auto transition-opacity duration-150', (loading || !rowsCurrent) && 'opacity-60 pointer-events-none')}>
            <table className="w-full table-fixed border-collapse text-left md:table-auto">
              <thead>
                <tr className="border-b border-line text-xs font-semibold text-ink-faint">
                  <th className="w-10 px-4 py-3">
                    <input
                      type="checkbox"
                      className="h-4 w-4 accent-sky-500"
                      disabled={!rowsCurrent || loading}
                      checked={items.length > 0 && selectedItems.length === items.length}
                      onChange={e => setSelected(e.target.checked ? new Set(items.map(item => item.Id)) : new Set())}
                    />
                  </th>
                  <th className="px-2 py-3 md:px-4">媒体</th>
                  <th className="hidden px-4 py-3 md:table-cell">类型</th>
                  <th className="hidden px-4 py-3 md:table-cell">年份</th>
                  <th className="hidden px-4 py-3 md:table-cell">来源 ID</th>
                  <th className="hidden px-4 py-3 md:table-cell">状态</th>
                  <th className="w-20 px-2 py-3 md:w-auto md:px-4">操作</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-line text-[13.5px]">
                {items.map(item => (
                  <tr
                    key={item.Id}
                    onClick={() => setEditingId(item.Id)}
                    className="cursor-pointer transition-colors hover:bg-subtle/60"
                  >
                    <td className="px-4 py-2.5" onClick={e => e.stopPropagation()}>
                      <input
                        type="checkbox"
                        className="h-4 w-4 accent-sky-500"
                        disabled={!rowsCurrent || loading}
                        checked={rowsCurrent && selected.has(item.Id)}
                        onChange={() => toggle(item.Id)}
                      />
                    </td>
                    <td className="px-2 py-2.5 md:px-4">
                      <div className="flex items-center gap-3 md:min-w-[200px]">
                        <ItemThumbnail item={item} compact />
                        <div className="min-w-0">
                          <div className="font-medium text-ink truncate max-w-[340px]">{item.Name}</div>
                          <div className="hidden text-xs text-ink-faint truncate max-w-[340px] md:block">
                            {item.SeriesName || item.Overview || '-'}
                          </div>
                          <div className="text-xs text-ink-faint md:hidden">
                            {[VIDEO_TYPE_LABELS[item.Type] || item.Type, item.ProductionYear].filter(Boolean).join(' · ')}
                          </div>
                        </div>
                      </div>
                      <div className="mt-2 md:hidden"><ScrapeStatus item={item} /></div>
                    </td>
                    <td className="hidden px-4 py-2.5 text-xs text-ink-muted md:table-cell">{VIDEO_TYPE_LABELS[item.Type] || item.Type}</td>
                    <td className="hidden px-4 py-2.5 text-xs text-ink-muted tabular-nums md:table-cell">{item.ProductionYear || '-'}</td>
                    <td className="hidden px-4 py-2.5 font-mono text-xs text-ink-faint md:table-cell">
                      {item.ProviderIds.Tmdb || item.ProviderIds.Tvdb || item.ProviderIds.Imdb || item.ProviderIds.Bangumi || '-'}
                    </td>
                    <td className="hidden px-4 py-2.5 md:table-cell">
                      <ScrapeStatus item={item} />
                    </td>
                    <td className="px-2 py-2.5 md:px-4" onClick={event => event.stopPropagation()}>
                      <Button
                        variant="ghost"
                        size="sm"
                        disabled={!rowsCurrent || loading}
                        onClick={() => setIdentifying(item)}
                        aria-label={`识别 ${item.Name}`}
                      >
                        <Search className="h-3.5 w-3.5" />
                        识别
                      </Button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>

      <Pagination
        page={page}
        totalPages={Math.ceil(total / PAGE_SIZE)}
        total={total}
        disabled={loading}
        onChange={setPage}
      />

      {identifying && (
        <ItemDetailModal
          key={identifying.Id}
          itemId={identifying.Id}
          initialItem={identifying}
          initialTab="scrape"
          scrapeIssue={currentIssue ? scrapeBadge(currentIssue)?.detail : undefined}
          onClose={() => setIdentifying(null)}
          onRefresh={() => {
            invalidateViewCache(['page:media:', 'page:home', 'page:collections', 'page:metadata:'])
            void load()
          }}
        />
      )}
      {editingId && (
        <ItemEditor key={editingId} itemId={editingId} onClose={() => setEditingId(null)} onSaved={() => void load()} />
      )}
    </div>
  )
}
