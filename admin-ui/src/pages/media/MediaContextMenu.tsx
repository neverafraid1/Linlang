import type { BaseItem } from '../../api'
import type { Library } from './mediaViews'
import type { useMediaContextMenu } from './useMediaContextMenu'
import { isMediaParent, type MediaNavigation } from './useMediaNavigation'

type MediaContextMenuProps = NonNullable<ReturnType<typeof useMediaContextMenu>['menu']> & {
  search: string
  handleItemClick: (item: BaseItem, library?: Library) => void
  openItemDetail: MediaNavigation['openItemDetail']
}

export default function MediaContextMenu({
  contextMenu, isAdmin, search, close, handleContextRefresh, handleUserState, handleItemClick, openItemDetail,
}: MediaContextMenuProps) {
  return (
    <div
      className="popover-anim fixed z-[450] w-52 rounded-xl border border-line-strong bg-surface p-1.5 shadow-xl"
      style={{ left: contextMenu.x, top: contextMenu.y }}
      onClick={event => event.stopPropagation()}
    >
      {isMediaParent(contextMenu.item) && !search && (
        <button
          type="button"
          className="flex w-full items-center rounded-lg px-2.5 py-2 text-left text-[13px] text-ink hover:bg-subtle"
          onClick={() => {
            close()
            handleItemClick(contextMenu.item, contextMenu.library)
          }}
        >
          打开
        </button>
      )}
      {isAdmin && contextMenu.item.Type !== 'BoxSet' && (
        <button
          type="button"
          className="flex w-full items-center rounded-lg px-2.5 py-2 text-left text-[13px] text-ink hover:bg-subtle"
          onClick={() => {
            close()
            openItemDetail(contextMenu.item, 'scrape')
          }}
        >
          识别
        </button>
      )}
      <button
        type="button"
        className="flex w-full items-center rounded-lg px-2.5 py-2 text-left text-[13px] text-ink hover:bg-subtle"
        onClick={() => void handleUserState(contextMenu.item, 'favorite')}
      >
        {contextMenu.item.UserData?.IsFavorite ? '取消收藏' : '收藏'}
      </button>
      {contextMenu.item.Type !== 'BoxSet' && (
        <button
          type="button"
          className="flex w-full items-center rounded-lg px-2.5 py-2 text-left text-[13px] text-ink hover:bg-subtle"
          onClick={() => void handleUserState(contextMenu.item, 'played')}
        >
          {contextMenu.item.UserData?.Played ? '标为未播放' : '标为已播放'}
        </button>
      )}
      <button
        type="button"
        className="flex w-full items-center rounded-lg px-2.5 py-2 text-left text-[13px] text-ink hover:bg-subtle"
        onClick={() => { close(); openItemDetail(contextMenu.item, 'info') }}
      >
        查看详情
      </button>
      {isAdmin && contextMenu.item.Type !== 'BoxSet' && (
        <>
          <button
            type="button"
            className="flex w-full items-center rounded-lg px-2.5 py-2 text-left text-[13px] text-ink hover:bg-subtle"
            onClick={() => void handleContextRefresh(contextMenu.item, false)}
          >
            刷新元数据
          </button>
          <div className="my-1 h-px bg-line" />
          <button
            type="button"
            className="flex w-full items-center rounded-lg px-2.5 py-2 text-left text-[13px] text-danger hover:bg-danger-soft"
            onClick={() => void handleContextRefresh(contextMenu.item, true)}
          >
            重新刮削（覆盖）
          </button>
        </>
      )}
    </div>
  )
}
