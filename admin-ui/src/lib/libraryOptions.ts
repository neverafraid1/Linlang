import { validateNumericDraft } from './numericInput.js'
import {
  DEFAULT_IMAGE_OPTIONS_BY_TYPE,
  IMAGE_TYPE_LABELS,
  type ImageOption,
  type LibraryOptions,
  type TypeOption,
} from '../types/library.js'

export const LIBRARY_SAMPLE_IGNORE_MIN_MB = 0
export const LIBRARY_SAMPLE_IGNORE_MAX_MB = 4096
export const LIBRARY_MIN_COLLECTION_ITEMS_MIN = 1
export const LIBRARY_MIN_COLLECTION_ITEMS_MAX = 20
export const LIBRARY_IMAGE_LIMIT_MIN = 0
export const LIBRARY_IMAGE_LIMIT_MAX = 10
export const LIBRARY_IMAGE_MIN_WIDTH_MIN = 0
export const LIBRARY_IMAGE_MIN_WIDTH_MAX = 7680

export interface LibraryImageOptionDraft {
  Limit?: string
  MinWidth?: string
}

export interface LibraryNumericDraft {
  sampleIgnoreMb?: string
  minCollectionItems?: string
  imageOptions?: Record<string, LibraryImageOptionDraft>
}

export function imageOptionDraftKey(mediaType: string, imageType: string): string {
  return `${mediaType}:${imageType.toLowerCase()}`
}

function mediaTypeLabel(type: string): string {
  switch (type) {
    case 'Movie': return '电影'
    case 'Series': return '剧集'
    case 'Season': return '季'
    case 'Episode': return '单集'
    default: return type
  }
}

function defaultImageRowsFor(mediaType: string): ImageOption[] {
  return DEFAULT_IMAGE_OPTIONS_BY_TYPE[mediaType] || [{ Type: 'Primary', Limit: 1, MinWidth: 0 }]
}

/**
 * Validates all string numeric drafts in the library options editor (Fail-Closed)
 * and merges valid numeric edits onto `options` while preserving extra server properties
 * and inherited `TypeOptions` when untouched.
 */
export function applyLibraryNumericDrafts(
  options: LibraryOptions,
  collectionType: string,
  draft: LibraryNumericDraft,
  providers: TypeOption[] = options.TypeOptions ?? [],
): { options: LibraryOptions | null; errors: string[] } {
  let next: LibraryOptions = options
  let cloned = false
  const ensureClone = () => {
    if (!cloned) {
      next = { ...options }
      cloned = true
    }
  }
  const errors: string[] = []

  if (draft.sampleIgnoreMb !== undefined) {
    const parsed = validateNumericDraft(
      draft.sampleIgnoreMb,
      LIBRARY_SAMPLE_IGNORE_MIN_MB,
      LIBRARY_SAMPLE_IGNORE_MAX_MB,
    )
    if (parsed.value === null) {
      errors.push(`忽略样片阈值（MB）：${parsed.error}`)
    } else {
      const baselineMb = Math.round((options.SampleIgnoreSize ?? 0) / (1024 * 1024))
      if (parsed.value !== baselineMb) {
        ensureClone()
        next.SampleIgnoreSize = parsed.value * 1024 * 1024
      }
    }
  }

  if (collectionType === 'movies' && draft.minCollectionItems !== undefined) {
    const parsed = validateNumericDraft(
      draft.minCollectionItems,
      LIBRARY_MIN_COLLECTION_ITEMS_MIN,
      LIBRARY_MIN_COLLECTION_ITEMS_MAX,
    )
    if (parsed.value === null) {
      errors.push(`合集最少电影数：${parsed.error}`)
    } else if (parsed.value !== (options.MinCollectionItems ?? 2)) {
      ensureClone()
      next.MinCollectionItems = parsed.value
    }
  }

  const imagePatchesByMedia = new Map<string, Map<string, Partial<Pick<ImageOption, 'Limit' | 'MinWidth'>>>>()
  for (const [key, entry] of Object.entries(draft.imageOptions ?? {})) {
    const sep = key.indexOf(':')
    if (sep <= 0) continue
    const mediaType = key.slice(0, sep)
    const imageTypeLower = key.slice(sep + 1)
    const defaults = defaultImageRowsFor(mediaType)
    const defaultRow = defaults.find(row => row.Type.toLowerCase() === imageTypeLower)
      ?? { Type: imageTypeLower, Limit: 0, MinWidth: 0 }
    const existingType = providers.find(option => option.Type === mediaType)
    const existingImage = existingType?.ImageOptions?.find(
      image => image.Type.toLowerCase() === imageTypeLower,
    )
    const currentLimit = existingImage?.Limit ?? defaultRow.Limit
    const currentMinWidth = existingImage?.MinWidth ?? defaultRow.MinWidth
    const imageLabel = IMAGE_TYPE_LABELS[defaultRow.Type] || defaultRow.Type
    const prefix = `${mediaTypeLabel(mediaType)} · ${imageLabel}`
    const rowPatch: Partial<Pick<ImageOption, 'Limit' | 'MinWidth'>> = {}

    if (entry.Limit !== undefined) {
      const parsed = validateNumericDraft(entry.Limit, LIBRARY_IMAGE_LIMIT_MIN, LIBRARY_IMAGE_LIMIT_MAX)
      if (parsed.value === null) {
        errors.push(`${prefix} 数量上限：${parsed.error}`)
      } else if (parsed.value !== currentLimit) {
        rowPatch.Limit = parsed.value
      }
    }

    if (entry.MinWidth !== undefined) {
      const parsed = validateNumericDraft(entry.MinWidth, LIBRARY_IMAGE_MIN_WIDTH_MIN, LIBRARY_IMAGE_MIN_WIDTH_MAX)
      if (parsed.value === null) {
        errors.push(`${prefix} 最小宽度：${parsed.error}`)
      } else if (parsed.value !== currentMinWidth) {
        rowPatch.MinWidth = parsed.value
      }
    }

    if (Object.keys(rowPatch).length > 0) {
      let mediaPatches = imagePatchesByMedia.get(mediaType)
      if (!mediaPatches) {
        mediaPatches = new Map()
        imagePatchesByMedia.set(mediaType, mediaPatches)
      }
      mediaPatches.set(imageTypeLower, rowPatch)
    }
  }

  if (errors.length > 0) {
    return { options: null, errors }
  }

  if (imagePatchesByMedia.size > 0) {
    const nextTypes = providers.map(typeOption => ({ ...typeOption }))
    for (const [mediaType, rowPatches] of imagePatchesByMedia) {
      const defaults = defaultImageRowsFor(mediaType)
      let typeIndex = nextTypes.findIndex(option => option.Type === mediaType)
      if (typeIndex < 0) {
        nextTypes.push({
          Type: mediaType,
          MetadataFetchers: [],
          MetadataFetcherOrder: [],
          ImageFetchers: [],
          ImageFetcherOrder: [],
          ImageOptions: [],
        })
        typeIndex = nextTypes.length - 1
      }
      const nextImageOptions = [...(nextTypes[typeIndex].ImageOptions ?? [])]
      for (const [imageTypeLower, rowPatch] of rowPatches) {
        const existingIndex = nextImageOptions.findIndex(
          image => image.Type.toLowerCase() === imageTypeLower,
        )
        if (existingIndex >= 0) {
          nextImageOptions[existingIndex] = { ...nextImageOptions[existingIndex], ...rowPatch }
        } else {
          const defaultRow = defaults.find(row => row.Type.toLowerCase() === imageTypeLower)
            ?? { Type: imageTypeLower, Limit: 0, MinWidth: 0 }
          nextImageOptions.push({ ...defaultRow, ...rowPatch })
        }
      }
      nextTypes[typeIndex] = { ...nextTypes[typeIndex], ImageOptions: nextImageOptions }
    }
    ensureClone()
    next.TypeOptions = nextTypes
  }

  return { options: next, errors: [] }
}

function validateOptions(options: LibraryOptions, source: 'persisted' | 'draft') {
  if (!options || typeof options !== 'object' || Array.isArray(options)) throw new Error('媒体库配置无效')
  const draft = source === 'draft'
  const invalid = (key: keyof LibraryOptions, valid: (value: unknown) => boolean) =>
    key in options && !(draft && options[key] === null) && !valid(options[key])
  const isBoolean = (value: unknown) => typeof value === 'boolean'
  const sentinel = (value: unknown) => typeof value === 'string' && (draft && value === '' ||
    !!value && value.trim() === value && !/^(?:\.|\.\.)$|[\\/\0]/.test(value))
  if (invalid('LinlangAllowMassDelete', isBoolean) || invalid('AllowMassDeletionOnScan', isBoolean)
    || invalid('LinlangMountSentinelFile', sentinel) || invalid('MountSentinelFile', sentinel)
    || invalid('MassDeletionMinItems', value => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0)
    || invalid('MassDeletionThresholdPercent', value => typeof value === 'number' && value >= 0 && value <= 100)) {
    throw new Error('媒体库删除保护配置无效，请检查服务器设置')
  }

  const types = options.TypeOptions
  if (types !== undefined && (!Array.isArray(types) || types.some(type =>
    typeof type?.Type !== 'string' || !type.Type.trim()
    || [type.MetadataFetchers, type.MetadataFetcherOrder, type.ImageFetchers, type.ImageFetcherOrder]
      .some(list => list != null && (!Array.isArray(list) || list.some(entry => typeof entry !== 'string')))
    || (type.ImageOptions != null && (!Array.isArray(type.ImageOptions)
      || type.ImageOptions.some(image => typeof image?.Type !== 'string' || !image.Type.trim())))
  ))) throw new Error('媒体库下载器配置无效，请检查服务器设置')
}

// Only an intentional draft edit can use the API's null/empty clear markers.
export function validateLibraryOptions(options: LibraryOptions) {
  validateOptions(options, 'persisted')
}

export function libraryOptionsSnapshot(options: LibraryOptions | undefined) {
  if (options === undefined) return undefined
  validateLibraryOptions(options)
  const { PathInfos, ...snapshot } = options
  return snapshot
}

// The Emby endpoint replaces the whole object. Compare against a fresh read
// before sending it, preserving fields this version of the editor doesn't own.
export function libraryOptionsUpdate(
  original: LibraryOptions | undefined,
  current: LibraryOptions | undefined,
  draft: LibraryOptions,
) {
  const expected = libraryOptionsSnapshot(original)
  const latest = libraryOptionsSnapshot(current)
  if (JSON.stringify(expected) !== JSON.stringify(latest)) {
    throw new Error('媒体库设置已更新，请重新打开设置后再保存')
  }
  validateOptions(draft, 'draft')
  const { PathInfos, ...edited } = draft
  const changes = Object.entries(edited).filter(([key, value]) =>
    JSON.stringify(value) !== JSON.stringify(original?.[key as keyof LibraryOptions]))
  if (!changes.length) return null
  const payload: Record<string, unknown> = { ...latest, ...Object.fromEntries(changes) }
  // create_library_options preserves inheritance only when the key is
  // omitted. An explicit [] is expanded into a persisted provider list.
  if (Array.isArray(payload.TypeOptions) && !payload.TypeOptions.length) delete payload.TypeOptions
  return payload
}
