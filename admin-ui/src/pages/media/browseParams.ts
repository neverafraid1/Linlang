import { PAGE_SIZE, type Library } from './mediaViews.js'

export const BROWSE_FIELDS = [
  'RunTimeTicks',
  'OfficialRating',
  'CommunityRating',
  'UserData',
  'ChildCount',
  'Overview',
].join(',')

export function includeTypesForLibrary(library?: Library | null): string {
  const kind = library?.CollectionType?.toLowerCase()
  if (kind === 'tvshows') return 'Series'
  if (kind === 'movies') return 'Movie'
  if (kind === 'boxsets') return 'BoxSet'
  return 'Movie,Series'
}

function includeTypesForCurrentView(search: string, parentType: string | undefined, activeLibrary: Library | null) {
  if (search) return 'Movie,Series,Season,Episode'
  if (parentType === 'Series') return 'Season'
  if (parentType === 'Season') return 'Episode'
  if (parentType === 'BoxSet') return undefined
  return includeTypesForLibrary(activeLibrary)
}

interface BrowseParams {
  page: number
  parentId?: string
  parentType?: string
  activeLibrary: Library | null
  requestedLibraryId: string | null
  search: string
  sortBy: string
  sortOrder: string
  userId: string
}

export function browseParams({
  page, parentId, parentType, activeLibrary, requestedLibraryId, search, sortBy, sortOrder, userId,
}: BrowseParams) {
  const isOrderedTvParent = parentType === 'Series' || parentType === 'Season'
  const includeTypes = includeTypesForCurrentView(search, parentType, activeLibrary)
  const params: Record<string, string | number | boolean> = {
    Recursive: !!search,
    StartIndex: page * PAGE_SIZE,
    Limit: PAGE_SIZE,
    Fields: BROWSE_FIELDS,
    ExcludeItemTypes: 'Folder,CollectionFolder',
  }
  if (includeTypes) {
    params.IncludeItemTypes = includeTypes
  }
  if (parentType === 'BoxSet') {
    if (sortBy !== 'Default') {
      params.SortBy = sortBy
      params.SortOrder = sortOrder
    }
  } else {
    params.SortBy = isOrderedTvParent ? 'IndexNumber' : sortBy
    params.SortOrder = isOrderedTvParent ? 'Ascending' : sortOrder
  }
  if (userId) params.UserId = userId
  const parent = parentId || activeLibrary?.Id || requestedLibraryId
  if (parent) params.ParentId = parent
  if (search) params.SearchTerm = search
  return params
}
