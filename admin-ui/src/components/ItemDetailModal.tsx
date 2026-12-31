import { useCallback, useEffect, useRef, useState } from 'react'
import type { BaseItem } from '../api'
import { useCurrentUser } from '../lib/useCurrentUser'
import VirtualEpisodes, { episodeTabs } from './VirtualEpisodes'
import IdentificationPanel from './item-detail/IdentificationPanel'
import { ItemHeader, ItemOverviewPanel, PeoplePanel } from './item-detail/ItemOverviewPanel'
import MediaStreamsPanel from './item-detail/MediaStreamsPanel'
import SubtitleManager from './item-detail/SubtitleManager'
import { useItemDetail } from './item-detail/useItemDetail'
import { useItemIdentification } from './item-detail/useItemIdentification'
import { Dialog, DialogContent, DialogHeader, DialogTitle } from './ui/dialog'
import { AlertBanner, LoadingState } from './ui/primitives'
import { Tabs, TabsContent, TabsList, TabsTrigger } from './ui/tabs'

export { ITEM_FIELDS } from './item-detail/useItemDetail'
export type DetailTab = 'info' | 'media' | 'people' | 'subtitles' | 'scrape' | typeof episodeTabs[number]['value']

interface ItemDetailModalProps {
  itemId: string
  initialItem?: Partial<BaseItem> | null
  initialItemComplete?: boolean
  initialTab?: DetailTab
  scrapeIssue?: string | null
  onClose: () => void
  onRefresh?: () => void
}

export default function ItemDetailModal({
  itemId,
  initialItem,
  initialItemComplete = false,
  initialTab = 'info',
  scrapeIssue,
  onClose,
  onRefresh,
}: ItemDetailModalProps) {
  const { isAdmin } = useCurrentUser()
  const clampTab = useCallback(
    (tab: DetailTab): DetailTab => (!isAdmin && tab === 'scrape' ? 'info' : tab),
    [isAdmin],
  )
  const [activeTab, setActiveTab] = useState<DetailTab>(() => clampTab(initialTab))
  const tabBodyRef = useRef<HTMLDivElement>(null)

  const scrollToTop = useCallback(() => {
    if (tabBodyRef.current) tabBodyRef.current.scrollTop = 0
  }, [])

  useEffect(() => {
    setActiveTab(clampTab(initialTab))
  }, [clampTab, initialTab, itemId])

  useEffect(scrollToTop, [activeTab, scrollToTop])

  const { item, detailLoading, detailError, notifyRefresh, captureDetail } = useItemDetail(
    itemId, initialItem, initialItemComplete, onRefresh,
  )
  const identification = useItemIdentification({
    item, itemId, isAdmin, active: activeTab === 'scrape', detailLoading, initialItemComplete,
    captureDetail, notifyRefresh, onRefresh, scrollToTop,
  })

  return (
    <Dialog open onOpenChange={open => { if (!open) onClose() }}>
      <DialogContent className="w-[min(820px,calc(100vw-32px))] h-[min(760px,88vh)] p-0 flex flex-col overflow-hidden">
        {!item ? (
          <div className="flex flex-1 flex-col">
            <div className="px-6 pt-5 pb-3 border-b border-line shrink-0">
              <DialogHeader className="mb-0">
                <DialogTitle>媒体详情</DialogTitle>
              </DialogHeader>
            </div>
            <div className="flex-1 flex items-center justify-center p-6">
              {detailError ? <AlertBanner tone="error">{detailError}</AlertBanner> : <LoadingState />}
            </div>
          </div>
        ) : (
          <>
            <ItemHeader item={item} />

            <Tabs
              value={item.Type !== 'Series' && episodeTabs.some(tab => tab.value === activeTab) ? 'info' : activeTab}
              onValueChange={v => setActiveTab(v as DetailTab)}
              className="flex min-h-0 flex-1 flex-col"
            >
              <div className="px-6 border-b border-line shrink-0 bg-surface">
                <TabsList className="border-b-0">
                  <TabsTrigger value="info">基本信息</TabsTrigger>
                  {item.Type === 'Series' && episodeTabs.map(tab => (
                    <TabsTrigger key={tab.value} value={tab.value}>{tab.label}</TabsTrigger>
                  ))}
                  <TabsTrigger value="media">媒体信息</TabsTrigger>
                  <TabsTrigger value="people">演职人员</TabsTrigger>
                  {(item.Type === 'Movie' || item.Type === 'Episode') && (
                    <TabsTrigger value="subtitles">字幕</TabsTrigger>
                  )}
                  {isAdmin && <TabsTrigger value="scrape">识别</TabsTrigger>}
                </TabsList>
              </div>

              <div ref={tabBodyRef} className="flex-1 overflow-y-auto px-6 py-5">
                {detailError && <AlertBanner tone="error">{detailError}</AlertBanner>}

                {item.Type === 'Series' && episodeTabs.map(tab => (
                  <TabsContent key={tab.value} value={tab.value}>
                    <VirtualEpisodes key={item.Id} seriesId={item.Id} tab={tab} />
                  </TabsContent>
                ))}

                <TabsContent value="info">
                  <ItemOverviewPanel item={item} />
                </TabsContent>

                <TabsContent value="media" className="space-y-4">
                  <MediaStreamsPanel item={item} detailLoading={detailLoading} probe={identification} />
                </TabsContent>

                <TabsContent value="people">
                  <PeoplePanel item={item} detailLoading={detailLoading} />
                </TabsContent>

                <SubtitleManager
                  key={item.Id}
                  item={item}
                  isAdmin={isAdmin}
                  initialItemComplete={initialItemComplete}
                  notifyRefresh={notifyRefresh}
                />

                {isAdmin && (
                  <TabsContent value="scrape" className="space-y-5">
                    <IdentificationPanel
                      item={item}
                      detailLoading={detailLoading}
                      scrapeIssue={scrapeIssue}
                      identification={identification}
                    />
                  </TabsContent>
                )}
              </div>
            </Tabs>
          </>
        )}
      </DialogContent>
    </Dialog>
  )
}
