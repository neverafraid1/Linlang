import {
  applyLibraryNumericDrafts,
  imageOptionDraftKey,
  LIBRARY_IMAGE_LIMIT_MAX,
  LIBRARY_IMAGE_LIMIT_MIN,
  LIBRARY_IMAGE_MIN_WIDTH_MAX,
  LIBRARY_IMAGE_MIN_WIDTH_MIN,
  LIBRARY_MIN_COLLECTION_ITEMS_MAX,
  LIBRARY_MIN_COLLECTION_ITEMS_MIN,
  LIBRARY_SAMPLE_IGNORE_MAX_MB,
  LIBRARY_SAMPLE_IGNORE_MIN_MB,
  validateLibraryOptions,
  type LibraryImageOptionDraft,
  type LibraryNumericDraft,
} from '../lib/libraryOptions'
import { useCallback, useEffect, useRef, useState } from 'react'
import { GripVertical } from 'lucide-react'
import { api, type LocalizationCountry, type LocalizationOption } from '../api'
import {
  AUTO_REFRESH_INTERVAL_OPTIONS,
  AVAILABLE_IMAGE_FETCHERS,
  AVAILABLE_METADATA_FETCHERS,
  DEFAULT_IMAGE_OPTIONS_BY_TYPE,
  IMAGE_LANGUAGE_OPTIONS,
  IMAGE_TYPE_LABELS,
  LOCAL_METADATA_READERS,
  METADATA_LANGUAGES,
  type ImageOption,
  type LibraryOptions,
  type TypeOption,
} from '../types/library'
import { resolveEnabledProviders } from '../lib/libraryProviders'
import { validateNumericDraft } from '../lib/numericInput'
import { cn } from '../lib/utils'
import { Button } from './ui/button'
import { Dialog, DialogContent, DialogHeader, DialogTitle } from './ui/dialog'
import { Field, Input, NumericInput } from './ui/input'
import { AlertBanner } from './ui/primitives'
import { Select } from './ui/select'
import { SwitchRow } from './ui/switch'
import { Tabs, TabsContent, TabsList, TabsTrigger } from './ui/tabs'

const PROVIDER_LABELS: Record<string, string> = {
  Bangumi: 'Bangumi（动漫）',
}

const METADATA_PROVIDER_HINTS: Record<string, string> = {
  Bangumi: '适合日本动画/番剧，自动按季解析续集并补全中文名、单集简介与声优',
}

const IMAGE_PROVIDER_HINTS: Record<string, string> = {
  Bangumi: '适合日本动画/番剧，获取动漫主图与分季海报',
}

function ProviderList({
  providers,
  allProviders,
  providerHints,
  onChange,
}: {
  providers: string[]
  allProviders: string[]
  providerHints?: Record<string, string>
  onChange: (providers: string[]) => void
}) {
  const [dragIndex, setDragIndex] = useState<number | null>(null)
  const [overIndex, setOverIndex] = useState<number | null>(null)
  const enabled = providers.filter((provider, index) => providers.indexOf(provider) === index)
  const disabled = allProviders.filter(provider => !enabled.includes(provider))

  function toggle(provider: string) {
    onChange(enabled.includes(provider) ? enabled.filter(value => value !== provider) : [...enabled, provider])
  }

  function drop(index: number) {
    if (dragIndex === null || dragIndex === index) {
      setDragIndex(null)
      setOverIndex(null)
      return
    }
    const next = [...enabled]
    const [provider] = next.splice(dragIndex, 1)
    next.splice(index, 0, provider)
    onChange(next)
    setDragIndex(null)
    setOverIndex(null)
  }

  return (
    <div className="space-y-1.5">
      {[...enabled, ...disabled].map(provider => {
        const isEnabled = enabled.includes(provider)
        const enabledIndex = enabled.indexOf(provider)
        const label = PROVIDER_LABELS[provider] || provider
        const hint = providerHints?.[provider]
        return (
          <label
            key={provider}
            draggable={isEnabled}
            onDragStart={() => isEnabled && setDragIndex(enabledIndex)}
            onDragOver={event => {
              if (isEnabled) {
                event.preventDefault()
                setOverIndex(enabledIndex)
              }
            }}
            onDrop={() => isEnabled && drop(enabledIndex)}
            onDragEnd={() => {
              setDragIndex(null)
              setOverIndex(null)
            }}
            className={cn(
              'flex min-h-9 items-center gap-2.5 rounded-lg border px-3 py-2 text-[13px] transition-colors select-none',
              isEnabled
                ? 'border-line bg-subtle text-ink cursor-grab'
                : 'border-line bg-canvas/50 text-ink-faint opacity-75 cursor-pointer',
              isEnabled && overIndex === enabledIndex && 'border-accent ring-1 ring-accent/40',
            )}
          >
            <input
              type="checkbox"
              checked={isEnabled}
              onChange={() => toggle(provider)}
              className="h-4 w-4 shrink-0 accent-sky-500 cursor-pointer"
            />
            <span className="min-w-0 flex-1">
              <span className="block font-medium">{label}</span>
              {hint && (
                <span className="mt-0.5 block text-[11.5px] leading-snug text-ink-faint">
                  {hint}
                </span>
              )}
            </span>
            {isEnabled && <GripVertical className="h-4 w-4 shrink-0 text-ink-faint" />}
          </label>
        )
      })}
    </div>
  )
}

function resolvedImageOptions(type: string, configured?: ImageOption[]): ImageOption[] {
  const defaults = DEFAULT_IMAGE_OPTIONS_BY_TYPE[type] || [{ Type: 'Primary', Limit: 1, MinWidth: 0 }]
  if (!configured || configured.length === 0) {
    return defaults.map(item => ({ ...item }))
  }
  return defaults.map(def => {
    const matched = configured.find(entry => entry.Type.toLowerCase() === def.Type.toLowerCase())
    return matched ? { Type: def.Type, Limit: matched.Limit, MinWidth: matched.MinWidth } : { ...def }
  })
}

function ImageOptionsTable({
  type,
  imageOptions,
  drafts,
  onDraftChange,
  onToggleRow,
}: {
  type: string
  imageOptions: ImageOption[]
  drafts: Record<string, LibraryImageOptionDraft>
  onDraftChange: (imageType: string, field: 'Limit' | 'MinWidth', raw: string) => void
  onToggleRow: (row: ImageOption, enabled: boolean) => void
}) {
  const rows = resolvedImageOptions(type, imageOptions)

  return (
    <div className="rounded-lg border border-line bg-surface overflow-hidden">
      <div className="grid grid-cols-[minmax(0,1fr)_84px_96px] gap-2 border-b border-line bg-canvas/50 px-3 py-1.5 text-[11.5px] font-medium text-ink-faint">
        <span>图片类型</span>
        <span>数量上限</span>
        <span>最小宽度</span>
      </div>
      <div className="divide-y divide-line">
        {rows.map(row => {
          const rowDraft = drafts[imageOptionDraftKey(type, row.Type)]
          const enabled = row.Limit > 0 || rowDraft?.Limit !== undefined || rowDraft?.MinWidth !== undefined
          const imageLabel = IMAGE_TYPE_LABELS[row.Type] || row.Type
          return (
            <div key={row.Type} className="grid grid-cols-[minmax(0,1fr)_84px_96px] items-start gap-2 px-3 py-2">
              <label className="flex min-h-8 items-center gap-2 text-[13px] text-ink cursor-pointer select-none">
                <input
                  type="checkbox"
                  checked={enabled}
                  onChange={e => onToggleRow(row, e.target.checked)}
                  className="h-4 w-4 accent-sky-500 cursor-pointer"
                />
                <span className={cn(!enabled && 'text-ink-faint')}>
                  {imageLabel}
                </span>
              </label>
              <div className="min-w-0">
                <NumericInput
                  aria-label={`${imageLabel} 数量上限`}
                  min={LIBRARY_IMAGE_LIMIT_MIN}
                  max={LIBRARY_IMAGE_LIMIT_MAX}
                  disabled={!enabled}
                  value={rowDraft?.Limit ?? String(row.Limit)}
                  onDraftChange={raw => onDraftChange(row.Type, 'Limit', raw)}
                  className="h-8 px-2 text-xs tabular-nums"
                />
              </div>
              <div className="min-w-0">
                <NumericInput
                  aria-label={`${imageLabel} 最小宽度`}
                  min={LIBRARY_IMAGE_MIN_WIDTH_MIN}
                  max={LIBRARY_IMAGE_MIN_WIDTH_MAX}
                  disabled={!enabled}
                  value={rowDraft?.MinWidth ?? String(row.MinWidth)}
                  onDraftChange={raw => onDraftChange(row.Type, 'MinWidth', raw)}
                  placeholder="0"
                  className="h-8 px-2 text-xs tabular-nums"
                />
              </div>
            </div>
          )
        })}
      </div>
    </div>
  )
}

interface Props {
  libraryName: string
  collectionType: string
  options: LibraryOptions
  onChange: (options: LibraryOptions) => void
  onClose: () => void
  onSave?: (options: LibraryOptions) => void
  saving?: boolean
}

export default function LibraryOptionsEditor({
  libraryName,
  collectionType,
  options,
  onChange,
  onClose,
  onSave,
  saving,
}: Props) {
  const tabBodyRef = useRef<HTMLDivElement>(null)
  const [ignoredExtensionsText, setIgnoredExtensionsText] = useState(() =>
    (options.IgnoreFileExtensions || []).join(', '),
  )
  const [numericDraft, setNumericDraft] = useState<LibraryNumericDraft>({})
  const [metadataLanguages, setMetadataLanguages] = useState<LocalizationOption[]>(() =>
    METADATA_LANGUAGES.map(language => ({ Name: language.label, Value: language.value })),
  )
  const [countries, setCountries] = useState<LocalizationCountry[]>([])

  useEffect(() => {
    api.getLocalizationOptions().then(setMetadataLanguages).catch(() => {})
    api.getLocalizationCountries().then(setCountries).catch(() => {})
  }, [])

  const set = useCallback(
    <K extends keyof LibraryOptions>(key: K, value: LibraryOptions[K]) => {
      onChange({ ...options, [key]: value })
    },
    [options, onChange],
  )

  const inherited = !options.TypeOptions?.length
  const [defaults, setDefaults] = useState<TypeOption[]>([])
  const [providerError, setProviderError] = useState('')
  useEffect(() => {
    if (!inherited) return
    const controller = new AbortController()
    void api.getLibraryDefaults(collectionType, controller.signal).then(({ DefaultLibraryOptions }) => {
      if (controller.signal.aborted) return
      validateLibraryOptions(DefaultLibraryOptions)
      if (!DefaultLibraryOptions.TypeOptions?.length) throw new Error('服务器未返回默认下载器')
      setDefaults(DefaultLibraryOptions.TypeOptions)
    }).catch(error => {
      if (!controller.signal.aborted) setProviderError(error instanceof Error ? error.message : '默认下载器读取失败')
    })
    return () => controller.abort()
  }, [collectionType, inherited])
  const providers = inherited ? defaults : options.TypeOptions ?? []
  // Keep the original server choices even after a toggle replaces both fetchers and order.
  const [originalProviders] = useState(() => options.TypeOptions ?? [])
  function choices(type: string, kind: 'Image' | 'Metadata', available: string[]) {
    const source = (originalProviders.length ? originalProviders : defaults).find(option => option.Type === type)
    if (!source) return available
    const fetchers = kind === 'Image' ? source.ImageFetchers : source.MetadataFetchers
    const order = kind === 'Image' ? source.ImageFetcherOrder : source.MetadataFetcherOrder
    return [...new Set([...available, ...(fetchers ?? []), ...(order ?? [])])]
  }
  const providerNotice = inherited && (
    <p role="status" className="text-xs text-ink-muted">
      {providerError || (defaults.length ? '当前继承服务器默认下载器，修改后将保存为自定义配置。' : '正在读取默认下载器…')}
    </p>
  )

  function getTypeOption(type: string): TypeOption {
    return (
      providers.find(option => option.Type === type) || {
        Type: type,
        MetadataFetchers: [],
        MetadataFetcherOrder: [],
        ImageFetchers: [],
        ImageFetcherOrder: [],
        ImageOptions: [],
      }
    )
  }

  function setTypeOption(type: string, patch: Partial<TypeOption>) {
    const existing = providers.some(option => option.Type === type)
    const next = existing
      ? providers.map(option => (option.Type === type ? { ...option, ...patch } : option))
      : [...providers, { ...getTypeOption(type), ...patch }]
    set('TypeOptions', next)
  }

  const mediaTypes =
    collectionType === 'movies' ? ['Movie'] : collectionType === 'tvshows' ? ['Series', 'Season', 'Episode'] : []
  const parseIgnoredExtensions = (raw: string) =>
    raw
      .split(',')
      .map(value => value.trim().replace(/^\./, ''))
      .filter(Boolean)
  const metadataLanguageOptions = [
    { value: '', label: '跟随服务器默认' },
    ...metadataLanguages.map(language => ({ value: language.Value, label: language.Name })),
  ]
  const countryOptions = [
    { value: '', label: '跟随服务器默认' },
    ...countries.map(country => ({
      value: country.TwoLetterISORegionName || country.Name,
      label: country.DisplayName || country.EnglishName || country.Name,
    })),
  ]
  const disabledLocalReaders = new Set(
    (options.DisabledLocalMetadataReaders || []).map(reader => reader.toLowerCase()),
  )
  const localMetadataReaders = (options.LocalMetadataReaderOrder?.length
    ? options.LocalMetadataReaderOrder
    : LOCAL_METADATA_READERS
  ).filter(reader => !disabledLocalReaders.has(reader.toLowerCase()))
  const sampleIgnoreMb = Math.round((options.SampleIgnoreSize ?? 0) / (1024 * 1024))
  const sampleIgnoreDraft = numericDraft.sampleIgnoreMb ?? String(sampleIgnoreMb)
  const minCollectionItemsDraft = numericDraft.minCollectionItems ?? String(options.MinCollectionItems ?? 2)
  const numericValidation = applyLibraryNumericDrafts(options, collectionType, numericDraft, providers)
  const hasNumericErrors = numericValidation.errors.length > 0
  const minCollectionItemsError = collectionType === 'movies' && numericDraft.minCollectionItems !== undefined
    ? validateNumericDraft(
        numericDraft.minCollectionItems,
        LIBRARY_MIN_COLLECTION_ITEMS_MIN,
        LIBRARY_MIN_COLLECTION_ITEMS_MAX,
      ).error
    : null
  const showMinCollectionItems = Boolean(options.ImportCollections) || Boolean(minCollectionItemsError)

  function updateImageOptionDraft(mediaType: string, imageType: string, field: 'Limit' | 'MinWidth', raw: string) {
    const key = imageOptionDraftKey(mediaType, imageType)
    setNumericDraft(current => ({
      ...current,
      imageOptions: {
        ...current.imageOptions,
        [key]: { ...current.imageOptions?.[key], [field]: raw },
      },
    }))
  }

  function toggleImageOptionRow(mediaType: string, currentImages: ImageOption[], row: ImageOption, enabled: boolean) {
    const nextLimit = enabled ? Math.max(1, row.Limit || 1) : 0
    const index = currentImages.findIndex(image => image.Type.toLowerCase() === row.Type.toLowerCase())
    const nextImages = index < 0
      ? [...currentImages, { ...row, Limit: nextLimit }]
      : currentImages.map((image, i) => (i === index ? { ...image, Limit: nextLimit } : image))
    setTypeOption(mediaType, { ImageOptions: nextImages })
    const key = imageOptionDraftKey(mediaType, row.Type)
    setNumericDraft(current => {
      if (!current.imageOptions?.[key]) return current
      const nextImageDrafts = { ...current.imageOptions }
      delete nextImageDrafts[key]
      return { ...current, imageOptions: nextImageDrafts }
    })
  }

  return (
    <Dialog open onOpenChange={open => { if (!open && !saving) onClose() }}>
      <DialogContent className="w-[min(760px,calc(100vw-32px))] h-[min(680px,88vh)] p-0 flex flex-col overflow-hidden">
        <div className="px-6 pt-5 pb-3 border-b border-line shrink-0">
          <DialogHeader className="mb-0">
            <DialogTitle>{libraryName}</DialogTitle>
          </DialogHeader>
        </div>

        <Tabs
          defaultValue="scan"
          onValueChange={() => { if (tabBodyRef.current) tabBodyRef.current.scrollTop = 0 }}
          className="flex min-h-0 flex-1 flex-col"
        >
          <div className="px-6 border-b border-line shrink-0 bg-surface">
            <TabsList className="border-b-0">
              <TabsTrigger value="scan">扫描与文件</TabsTrigger>
              <TabsTrigger value="metadata">元数据与刮削</TabsTrigger>
              <TabsTrigger value="images">图片下载</TabsTrigger>
            </TabsList>
          </div>

          <div ref={tabBodyRef} className="flex-1 overflow-y-auto px-6 py-5 space-y-5">
            <TabsContent value="scan" className="space-y-5">
              <div className="rounded-xl border border-line bg-canvas/40 px-4 py-1">
                <SwitchRow
                  label="实时监视"
                  checked={!!options.EnableRealtimeMonitor}
                  onCheckedChange={value => set('EnableRealtimeMonitor', value)}
                />
                <SwitchRow
                  label="忽略隐藏文件和目录"
                  checked={!!options.IgnoreHiddenFiles}
                  onCheckedChange={value => set('IgnoreHiddenFiles', value)}
                />
              </div>

              <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                <Field label="定期自动刷新">
                  <Select
                    value={String(options.AutomaticRefreshIntervalDays ?? 0)}
                    onValueChange={value => set('AutomaticRefreshIntervalDays', Number(value))}
                    options={AUTO_REFRESH_INTERVAL_OPTIONS}
                  />
                </Field>
                <Field label="忽略样片阈值（MB）" hint="含 sample 且小于此体积的文件将被跳过，0 为关闭">
                  <NumericInput
                    aria-label="忽略样片阈值（MB）"
                    min={LIBRARY_SAMPLE_IGNORE_MIN_MB}
                    max={LIBRARY_SAMPLE_IGNORE_MAX_MB}
                    value={sampleIgnoreDraft}
                    onDraftChange={sampleIgnoreMb => setNumericDraft(current => ({ ...current, sampleIgnoreMb }))}
                  />
                </Field>
              </div>

              <Field label="忽略的扩展名">
                <Input
                  value={ignoredExtensionsText}
                  onChange={event => setIgnoredExtensionsText(event.target.value)}
                  placeholder="iso, img"
                />
              </Field>

              <div className="rounded-xl border border-danger/25 bg-danger-soft/50 px-4 py-1">
                <SwitchRow
                  label="深度删除 STRM 本地目标"
                  hint="删除 .strm 时同步删除其指向的本地文件，不可恢复（不删远程 URL）"
                  danger
                  checked={!!options.LinlangDeepDelete}
                  onCheckedChange={value => set('LinlangDeepDelete', value)}
                />
              </div>
            </TabsContent>

            <TabsContent value="metadata" className="space-y-5">
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                <Field label="首选语言">
                  <Select
                    value={options.PreferredMetadataLanguage ?? ''}
                    onValueChange={value => set('PreferredMetadataLanguage', value)}
                    options={metadataLanguageOptions}
                  />
                </Field>
                <Field label="国家 / 地区" hint="决定内容分级标准（无匹配时自动回退）">
                  <Select
                    value={options.MetadataCountryCode || ''}
                    onValueChange={value => set('MetadataCountryCode', value)}
                    options={countryOptions}
                  />
                </Field>
              </div>

              <div className="space-y-3 rounded-xl border border-line bg-canvas/40 p-4">
                <div className="text-[13px] font-semibold text-ink">本地元数据与图片</div>
                <ProviderList
                  providers={localMetadataReaders}
                  allProviders={LOCAL_METADATA_READERS}
                  onChange={enabled =>
                    onChange({
                      ...options,
                      LocalMetadataReaderOrder: enabled,
                      DisabledLocalMetadataReaders: LOCAL_METADATA_READERS.filter(reader => !enabled.includes(reader)),
                    })
                  }
                />
                <div className="pt-1">
                  <SwitchRow
                    label="保存元数据为 NFO"
                    checked={!!options.SaveLocalMetadata}
                    onCheckedChange={value => set('SaveLocalMetadata', value)}
                  />
                  <SwitchRow
                    label="保存图片到媒体文件夹"
                    checked={!!options.SaveArtworkIntoMediaFolders}
                    onCheckedChange={value => set('SaveArtworkIntoMediaFolders', value)}
                  />
                </div>
              </div>

              {collectionType === 'movies' && (
                <div className="space-y-3 rounded-xl border border-line bg-canvas/40 p-4">
                  <SwitchRow
                    label="自动导入 TMDB 合集"
                    checked={!!options.ImportCollections}
                    onCheckedChange={value => set('ImportCollections', value)}
                  />
                  {showMinCollectionItems && (
                    <Field label="合集最少电影数" className="max-w-[180px]">
                      <NumericInput
                        aria-label="合集最少电影数"
                        min={LIBRARY_MIN_COLLECTION_ITEMS_MIN}
                        max={LIBRARY_MIN_COLLECTION_ITEMS_MAX}
                        value={minCollectionItemsDraft}
                        onDraftChange={minCollectionItems => setNumericDraft(current => ({ ...current, minCollectionItems }))}
                      />
                    </Field>
                  )}
                </div>
              )}

              <div className="rounded-xl border border-line bg-canvas/40 px-4 py-1">
                <SwitchRow
                  label="启用成人内容元数据"
                  checked={!!options.EnableAdultMetadata}
                  onCheckedChange={value => set('EnableAdultMetadata', value)}
                />
              </div>

              {providerNotice}
              {providers.length > 0 && mediaTypes.map(type => {
                const option = getTypeOption(type)
                const metadataProviders = AVAILABLE_METADATA_FETCHERS[collectionType]?.[type] || []
                const label = type === 'Movie' ? '电影' : type === 'Series' ? '剧集' : type === 'Season' ? '季' : '单集'
                const enabledMetadata = resolveEnabledProviders(option.MetadataFetchers, option.MetadataFetcherOrder)
                return (
                  <div key={type} className="space-y-2.5 rounded-xl border border-line bg-canvas/40 p-4">
                    <div className="text-[13px] font-semibold text-ink">{label} · 元数据下载器</div>
                    <ProviderList
                      providers={enabledMetadata}
                      allProviders={choices(type, 'Metadata', metadataProviders)}
                      providerHints={METADATA_PROVIDER_HINTS}
                      onChange={providers =>
                        setTypeOption(type, { MetadataFetchers: providers, MetadataFetcherOrder: providers })
                      }
                    />
                  </div>
                )
              })}
            </TabsContent>

            <TabsContent value="images" className="space-y-5">
              <Field label="首选图片语言" className="max-w-[280px]">
                <Select
                  value={options.PreferredImageLanguage || ''}
                  onValueChange={value => set('PreferredImageLanguage', value)}
                  options={IMAGE_LANGUAGE_OPTIONS}
                />
              </Field>

              {providerNotice}
              {providers.length > 0 && mediaTypes.map(type => {
                const option = getTypeOption(type)
                const imageProviders = AVAILABLE_IMAGE_FETCHERS[collectionType]?.[type] || []
                const label = type === 'Movie' ? '电影' : type === 'Series' ? '剧集' : type === 'Season' ? '季' : '单集'
                const enabledImages = resolveEnabledProviders(option.ImageFetchers, option.ImageFetcherOrder)
                return (
                  <div key={type} className="space-y-3 rounded-xl border border-line bg-canvas/40 p-4">
                    <div className="text-[13px] font-semibold text-ink">{label}</div>
                    <div className="space-y-1.5">
                      <div className="text-xs text-ink-muted">图像获取器</div>
                      <ProviderList
                        providers={enabledImages}
                        allProviders={choices(type, 'Image', imageProviders)}
                        providerHints={IMAGE_PROVIDER_HINTS}
                        onChange={providers =>
                          setTypeOption(type, { ImageFetchers: providers, ImageFetcherOrder: providers })
                        }
                      />
                    </div>
                    <div className="space-y-1.5">
                      <div className="text-xs text-ink-muted">图片类型与分辨率</div>
                      <ImageOptionsTable
                        type={type}
                        imageOptions={option.ImageOptions || []}
                        drafts={numericDraft.imageOptions ?? {}}
                        onDraftChange={(imageType, field, raw) => updateImageOptionDraft(type, imageType, field, raw)}
                        onToggleRow={(row, enabled) => toggleImageOptionRow(type, option.ImageOptions || [], row, enabled)}
                      />
                    </div>
                  </div>
                )
              })}
            </TabsContent>
          </div>
        </Tabs>

        {onSave && (
          <div className="border-t border-line bg-surface px-6 py-3.5 shrink-0 space-y-3">
            {hasNumericErrors && (
              <AlertBanner tone="error" className="mb-0">{numericValidation.errors.join('；')}</AlertBanner>
            )}
            <div className="flex items-center justify-end gap-2">
              <Button variant="ghost" onClick={onClose} disabled={saving}>取消</Button>
              <Button
                variant="primary"
                onClick={() => {
                  const resolved = applyLibraryNumericDrafts(options, collectionType, numericDraft, providers)
                  if (!resolved.options) return
                  onSave(
                    ignoredExtensionsText === (resolved.options.IgnoreFileExtensions || []).join(', ')
                      ? resolved.options
                      : { ...resolved.options, IgnoreFileExtensions: parseIgnoredExtensions(ignoredExtensionsText) },
                  )
                }}
                disabled={saving || hasNumericErrors}
              >
                {saving ? '保存中...' : '保存'}
              </Button>
            </div>
          </div>
        )}
      </DialogContent>
    </Dialog>
  )
}
