import type { RemoteSearchResult } from '../../api'

export const SEARCH_PROVIDER_OPTIONS = [
  { value: '', label: '全部' },
  { value: 'TheMovieDb', label: 'TMDB' },
  { value: 'TheTVDB', label: 'TVDB' },
  { value: 'Bangumi', label: 'Bangumi' },
]

export const ID_PROVIDERS = { Tmdb: 'TMDB', Tvdb: 'TVDB', Imdb: 'IMDb', Bangumi: 'Bangumi' }

function normalizeProviderKey(name?: string): string {
  const key = (name || '').trim().toLowerCase()
  if (key === 'themoviedb' || key === 'tmdb') return 'themoviedb'
  if (key === 'thetvdb' || key === 'the tvdb' || key === 'tvdb') return 'thetvdb'
  if (key === 'bangumi' || key === 'bgm') return 'bangumi'
  return key
}

function formatSearchProviderLabel(name?: string): string {
  const key = normalizeProviderKey(name)
  if (key === 'themoviedb') return 'TMDB'
  if (key === 'thetvdb') return 'TVDB'
  if (key === 'bangumi') return 'Bangumi'
  return name || ''
}

export function resultProviderLabel(result: RemoteSearchResult): string {
  const fromName = formatSearchProviderLabel(result.SearchProviderName)
  if (fromName) return fromName
  if (result.ProviderIds?.Bangumi) return 'Bangumi'
  if (result.ProviderIds?.Tmdb) return 'TMDB'
  if (result.ProviderIds?.Tvdb) return 'TVDB'
  return ''
}

export function matchesSearchProvider(result: RemoteSearchResult, filter: string): boolean {
  if (!filter) return true
  const target = normalizeProviderKey(filter)
  const resultProvider = normalizeProviderKey(result.SearchProviderName)
  if (resultProvider) return resultProvider === target
  if (target === 'themoviedb') return Boolean(result.ProviderIds?.Tmdb)
  if (target === 'thetvdb') return Boolean(result.ProviderIds?.Tvdb)
  if (target === 'bangumi') return Boolean(result.ProviderIds?.Bangumi)
  return false
}
