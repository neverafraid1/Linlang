import { Button } from '../../components/ui/button'
import { Input } from '../../components/ui/input'
import { Card } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { issueFilters } from '../metadataIssues'
import type { MetadataIssues } from './useMetadataIssues'

const VIDEO_TYPES = [
  { value: '', label: '全部类型' },
  { value: 'Movie', label: '电影' },
  { value: 'Series', label: '剧集' },
  { value: 'Season', label: '季' },
  { value: 'Episode', label: '单集' },
]

export default function MetadataIssueFilters({
  libraryId, itemType, search, genre, studio, issueFilter, libraries, updateFilter,
}: MetadataIssues['filters']) {
  return (
    <Card className="mb-4 p-3.5">
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-2.5">
        <Select
          value={libraryId}
          onValueChange={libraryId => updateFilter({ libraryId })}
          options={[{ value: '', label: '全部媒体库' }, ...libraries.map(l => ({ value: l.Id, label: l.Name }))]}
        />
        <Select value={itemType} onValueChange={itemType => updateFilter({ itemType })} options={VIDEO_TYPES} />
        <Input value={search} onChange={e => updateFilter({ search: e.target.value })} placeholder="搜索标题" />
        <Input value={genre} onChange={e => updateFilter({ genre: e.target.value })} placeholder="类型" />
        <Input value={studio} onChange={e => updateFilter({ studio: e.target.value })} placeholder="制片公司" />
      </div>
      <div className="mt-3 flex flex-wrap gap-1.5" role="group" aria-label="元数据问题">
        {issueFilters.map(({ value, label }) => (
          <Button
            key={value}
            variant={issueFilter === value ? 'primary' : 'ghost'}
            size="sm"
            className="rounded-full"
            aria-pressed={issueFilter === value}
            onClick={() => updateFilter({ issueFilter: value })}
          >
            {label}
          </Button>
        ))}
      </div>
    </Card>
  )
}
