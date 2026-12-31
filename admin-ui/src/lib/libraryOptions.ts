import type { LibraryOptions } from '../types/library'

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
