import { Check, RefreshCw } from 'lucide-react'
import { remoteImageUrl, type BaseItem } from '../../api'
import { cn } from '../../lib/utils'
import SafeImage from '../SafeImage'
import { Button } from '../ui/button'
import { Field, Input } from '../ui/input'
import { AlertBanner, Badge, Pagination } from '../ui/primitives'
import { Select } from '../ui/select'
import { ID_PROVIDERS, SEARCH_PROVIDER_OPTIONS, resultProviderLabel } from './searchProviders'
import type { ItemIdentification } from './useItemIdentification'

interface IdentificationPanelProps {
  item: BaseItem
  detailLoading: boolean
  scrapeIssue?: string | null
  identification: ItemIdentification
}

export default function IdentificationPanel({ item, detailLoading, scrapeIssue, identification }: IdentificationPanelProps) {
  const {
    canRefreshChildren, recursiveRefresh, setRecursiveRefresh, scraping, reviewing, scrapeMsg,
    scrapeError, handleScrape, canIdentify, handleApply, manualIds, setManualIds, searchProvider,
    changeProvider, searching, handleSearch, searchName, setSearchName, searchYear, setSearchYear,
    editSearch, searchPage, setSearchPage, visibleSearchResults, hasResults,
  } = identification

  return (
    <>
      <div className="flex flex-wrap items-center gap-2" inert={reviewing}>
        {canRefreshChildren && (
          <label className="mr-2 inline-flex items-center gap-2 text-xs text-ink-muted cursor-pointer">
            <input
              type="checkbox"
              className="h-4 w-4 accent-sky-500"
              checked={recursiveRefresh}
              onChange={e => setRecursiveRefresh(e.target.checked)}
            />
            刷新时包含子项目
          </label>
        )}
        <Button variant="secondary" size="sm" disabled={scraping} onClick={() => void handleScrape(false)}>
          <RefreshCw className={cn('h-3.5 w-3.5', scraping && 'animate-spin')} />
          刷新元数据
        </Button>
        <Button variant="danger-subtle" size="sm" disabled={scraping} onClick={() => void handleScrape(true)}>
          重新刮削
        </Button>
      </div>

      {scrapeIssue && <AlertBanner tone="info">上次刮削 · {scrapeIssue}</AlertBanner>}
      {reviewing && !scraping && <AlertBanner tone="info">正在核对条目与锁定状态…</AlertBanner>}
      {scrapeMsg && <AlertBanner tone="info">{scrapeMsg}</AlertBanner>}
      {scrapeError && <AlertBanner tone="error">{scrapeError}</AlertBanner>}

      {canIdentify && <div className="space-y-3 rounded-xl border border-line bg-canvas/40 p-4" inert={reviewing}>
        <div className="text-xs font-semibold text-ink-muted">指定外部 ID · 仅提交本次填写的值</div>
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-2.5">
          {Object.entries(ID_PROVIDERS).map(([provider, label]) => (
            <Field key={provider} label={label}>
              <Input
                aria-label={`${label} ID`}
                value={manualIds[provider] || ''}
                onChange={e => setManualIds({ ...manualIds, [provider]: e.target.value })}
                placeholder={item.ProviderIds?.[provider] ? `当前 ${item.ProviderIds[provider]}` : `${label} ID`}
              />
            </Field>
          ))}
        </div>
        <Button
          variant="secondary"
          size="sm"
          disabled={scraping || reviewing || detailLoading || !Object.values(manualIds).some(value => value.trim())}
          onClick={() => void handleApply()}
        >
          <Check className="h-3.5 w-3.5" />
          核对 ID
        </Button>
      </div>}

      {canIdentify && <div className="space-y-3 rounded-xl border border-line bg-canvas/40 p-4" inert={reviewing}>
        <div className="text-xs font-semibold text-ink-muted">搜索匹配</div>
        <div className="flex flex-wrap sm:flex-nowrap gap-2">
          <div className="w-28 shrink-0">
            <Select
              value={searchProvider}
              onValueChange={changeProvider}
              aria-label="元数据源"
              options={SEARCH_PROVIDER_OPTIONS}
            />
          </div>
          <Input
            value={searchName}
            onChange={e => { editSearch(); setSearchName(e.target.value) }}
            placeholder="名称"
            className="min-w-0 flex-1"
            onKeyDown={e => e.key === 'Enter' && void handleSearch()}
          />
          <Input
            value={searchYear}
            onChange={e => { editSearch(); setSearchYear(e.target.value) }}
            placeholder="年份"
            className="w-24 shrink-0"
            onKeyDown={e => e.key === 'Enter' && void handleSearch()}
          />
          <Button variant="secondary" disabled={searching} onClick={() => void handleSearch()} className="shrink-0">
            {searching ? '搜索中...' : '搜索'}
          </Button>
        </div>

        {visibleSearchResults.length > 0 && (
          <div className="max-h-72 space-y-2 overflow-y-auto pt-1">
            {visibleSearchResults.slice(searchPage * 4, searchPage * 4 + 4).map((r, i) => {
              const providerLabel = resultProviderLabel(r)
              return (
                <div key={i} className="flex items-center gap-3 rounded-lg border border-line bg-surface p-2.5">
                  <SafeImage
                    loading="lazy"
                    src={remoteImageUrl(r.ImageUrl)}
                    alt={r.Name}
                    className="h-14 w-9 shrink-0 rounded object-cover"
                    fallback={<div className="h-14 w-9 shrink-0 rounded bg-subtle" />}
                  />
                  <div className="min-w-0 flex-1">
                    <div className="flex items-center gap-1.5 min-w-0">
                      <div className="truncate text-[13px] font-semibold text-ink">{r.Name}</div>
                      {providerLabel && (
                        <Badge
                          tone={providerLabel === 'Bangumi' ? 'accent' : 'neutral'}
                          className="shrink-0"
                        >
                          {providerLabel}
                        </Badge>
                      )}
                    </div>
                    <div className="mt-0.5 flex flex-wrap items-center gap-x-2 gap-y-0.5 text-xs text-ink-faint">
                      {r.ProductionYear && <span>{r.ProductionYear}</span>}
                      {r.ProviderIds?.Tmdb && <span className="font-mono">TMDB:{r.ProviderIds.Tmdb}</span>}
                      {r.ProviderIds?.Tvdb && <span className="font-mono">TVDB:{r.ProviderIds.Tvdb}</span>}
                      {r.ProviderIds?.Bangumi && <span className="font-mono">BGM:{r.ProviderIds.Bangumi}</span>}
                      {r.ProviderIds?.Imdb && <span className="font-mono">{r.ProviderIds.Imdb}</span>}
                    </div>
                    {r.Overview && <div className="mt-0.5 truncate text-xs text-ink-muted">{r.Overview}</div>}
                  </div>
                  <Button
                    variant="secondary"
                    size="sm"
                    disabled={scraping || reviewing || detailLoading}
                    onClick={() => void handleApply(r)}
                  >
                    核对
                  </Button>
                </div>
              )
            })}
            <Pagination page={searchPage} totalPages={Math.ceil(visibleSearchResults.length / 4)} onChange={setSearchPage} />
          </div>
        )}

        {hasResults && visibleSearchResults.length === 0 && !scrapeError && (
          <div className="py-3 text-center text-xs text-ink-faint">
            当前来源下无匹配结果，可切换来源或修改搜索词后重试。
          </div>
        )}
      </div>}
    </>
  )
}
