export interface PageRequest {
  queryKey: string
  page: number
}

// T is the entire result for a page, including grouped grids or a summary.
export interface PageData<T> {
  items: T
  total: number
}

export type PageSnapshot<T> = PageRequest & PageData<T>

export interface PaginatedQuery<T> {
  requested: PageRequest | null
  committed: PageSnapshot<T> | null
  loading: boolean
  error: string
}

export function initialQuery<T>(committed: PageSnapshot<T> | null = null): PaginatedQuery<T> {
  return { requested: committed, committed, loading: false, error: '' }
}

function matches(request: PageRequest | null, active: PageRequest) {
  return request?.queryKey === active.queryKey && request.page === active.page
}

// Each read owns a distinct request object, including two refreshes of the same page.
export function startQuery<T>(state: PaginatedQuery<T>, request: PageRequest): PaginatedQuery<T> {
  return { ...state, requested: request, loading: true, error: '' }
}

export function commitQuery<T>(state: PaginatedQuery<T>, request: PageRequest, data: PageData<T>): PaginatedQuery<T> {
  if (state.requested !== request || !state.loading) return state
  return { requested: request, committed: { ...request, ...data }, loading: false, error: '' }
}

export function failQuery<T>(state: PaginatedQuery<T>, request: PageRequest, error: string): PaginatedQuery<T> {
  if (state.requested !== request || !state.loading) return state
  return { ...state, loading: false, error: error || '加载失败' }
}

export function queryResults<T>(state: PaginatedQuery<T>, active: PageRequest) {
  const current = matches(state.committed, active) ? state.committed : null
  const requested = matches(state.requested, active)
  const loading = !requested || state.loading
  const error = requested ? state.error : ''
  return {
    current, loading, error,
    isStale: !!state.committed && !current,
    hasCurrentResults: !!current,
    canAct: !!current && !loading && !error,
  }
}

export function selectedOnPage<T extends { Id: string; Name: string }>(items: T[], id: string | null) {
  return items.find(item => item.Id === id && item.Name?.trim()) ?? null
}
