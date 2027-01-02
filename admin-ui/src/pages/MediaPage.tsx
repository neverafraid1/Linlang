import { Film, ListVideo, Tv } from 'lucide-react'
import { useSearchParams } from 'react-router'
import type { BaseItem } from '../api'
import ItemDetailModal from '../components/ItemDetailModal'
import { Button, RefreshButton } from '../components/ui/button'
import { AlertBanner, Card, PageHeader } from '../components/ui/primitives'
import { invalidateUserMediaStateCaches } from '../lib/viewCache'
import MediaContextMenu from './media/MediaContextMenu'
import MediaFilterBar, { MediaBreadcrumbs } from './media/MediaFilterBar'
import MediaGrid from './media/MediaGrid'
import MediaParentBanner from './media/MediaParentBanner'
import type { Library } from './media/mediaViews'
import { useMediaBrowseResults } from './media/useMediaBrowseResults'
import { useMediaContextMenu } from './media/useMediaContextMenu'
import { useMediaLibraries } from './media/useMediaLibraries'
import { isMediaParent, useMediaNavigation, validMediaRoute } from './media/useMediaNavigation'

export default function MediaPage() {
  const [params] = useSearchParams()
  if (!validMediaRoute(params)) {
    return <AlertBanner tone="error">媒体编号无效或导航层级过深</AlertBanner>
  }
  return <MediaBrowser />
}

function MediaBrowser() {
  const root = useMediaLibraries()
  const { counts } = root
  const nav = useMediaNavigation(root.libraries)
  const { view, navigation, entryOrigin, openItemDetail, detailModal, closeItemDetail } = nav
  const { activeLibrary, currentParent, hierarchyRoutePending, navigationError, search } = view
  const parentDetail = currentParent?.detail
  const results = useMediaBrowseResults(view, root)
  const { loading, error, warning } = results
  const { openContextMenu, menu } = useMediaContextMenu(view.browseViewKey, results)

  function handleItemClick(item: BaseItem, library?: Library) {
    if (!results.stillActionable()) return
    if (!search && isMediaParent(item)) {
      results.rememberCurrentView()
      nav.openParent(item, library)
    } else {
      openItemDetail(item)
    }
  }

  function goToNavigationIndex(index: number) {
    results.rememberCurrentView()
    nav.goToNavigationIndex(index)
  }

  function handleRefresh() {
    root.reload()
    results.refresh(nav.retryNavigation)
  }

  function handleDetailRefresh() {
    invalidateUserMediaStateCaches()
    handleRefresh()
  }

  return (
    <div>
      <PageHeader
        title="媒体浏览"
        actions={
          <RefreshButton onClick={handleRefresh} spinning={loading} disabled={loading} />
        }
      />

      {counts && (
        <div className="mb-5 grid grid-cols-3 gap-3">
          {[
            { label: '电影', value: counts.MovieCount ?? 0, icon: Film },
            { label: '剧集', value: counts.SeriesCount ?? 0, icon: Tv },
            { label: '单集', value: counts.EpisodeCount ?? 0, icon: ListVideo },
          ].map(stat => {
            const Icon = stat.icon
            return (
              <Card key={stat.label} className="flex items-center justify-between p-4">
                <div>
                  <div className="text-xs text-ink-muted">{stat.label}</div>
                  <div className="mt-0.5 text-xl font-bold text-ink tabular-nums">{stat.value.toLocaleString()}</div>
                </div>
                <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-accent-soft text-accent">
                  <Icon className="h-4 w-4" />
                </div>
              </Card>
            )
          })}
        </div>
      )}

      <MediaFilterBar {...nav.filters} />
      <MediaBreadcrumbs
        activeLibrary={activeLibrary}
        navigation={navigation}
        entryOrigin={entryOrigin}
        goToNavigationIndex={goToNavigationIndex}
      />

      {!navigationError && (error || warning) && (
        <AlertBanner tone="error">{error || warning}</AlertBanner>
      )}

      {!navigationError && !hierarchyRoutePending && parentDetail && (
        <MediaParentBanner parentDetail={parentDetail} openItemDetail={openItemDetail} />
      )}

      {navigationError ? (
        <AlertBanner
          tone="error"
          action={
            <div className="flex shrink-0 gap-2">
              <Button variant="secondary" size="sm" onClick={handleRefresh}>重试</Button>
              <Button variant="secondary" size="sm" onClick={() => goToNavigationIndex(-1)}>
                返回媒体库
              </Button>
            </div>
          }
        >
          {navigationError}
        </AlertBanner>
      ) : (
        <MediaGrid
          view={view}
          results={results}
          navigateToPage={nav.navigateToPage}
          handleItemClick={handleItemClick}
          openContextMenu={openContextMenu}
        />
      )}

      {menu && (
        <MediaContextMenu
          {...menu}
          search={search}
          handleItemClick={handleItemClick}
          openItemDetail={openItemDetail}
        />
      )}

      {detailModal && (
        <ItemDetailModal
          key={detailModal.id}
          itemId={detailModal.id}
          initialItem={detailModal.item}
          initialItemComplete={detailModal.full}
          initialTab={detailModal.tab}
          onClose={closeItemDetail}
          onRefresh={handleDetailRefresh}
        />
      )}
    </div>
  )
}
