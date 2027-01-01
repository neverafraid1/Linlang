import { useContext, useState } from 'react'
import { FolderInput, History, ListChecks, SlidersHorizontal, TextCursorInput } from 'lucide-react'
import { RefreshButton } from '../components/ui/button'
import { Badge, PageHeader } from '../components/ui/primitives'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../components/ui/tabs'
import { ReviewCount } from './archive/ReviewCount'
import { TasksTab } from './archive/TasksTab'
import { ReviewQueueTab } from './archive/ReviewQueueTab'
import { QualityProfilesTab } from './archive/QualityProfilesTab'
import { NamingRulesTab } from './archive/NamingRulesTab'
import { HistoryTab } from './archive/HistoryTab'

const tabs = [
  { id: 'tasks', title: '归档任务', icon: FolderInput, panel: TasksTab },
  { id: 'review', title: '待确认队列', icon: ListChecks, panel: ReviewQueueTab },
  { id: 'profiles', title: '质量权重与分桶', icon: SlidersHorizontal, panel: QualityProfilesTab },
  { id: 'naming', title: '命名、分类与纠偏', icon: TextCursorInput, panel: NamingRulesTab },
  { id: 'history', title: '归档历史', icon: History, panel: HistoryTab },
]

export default function ArchivePage() {
  const { count, refresh } = useContext(ReviewCount)
  const [revision, setRevision] = useState(0)
  return (
    <>
      <PageHeader title="归档与洗版" actions={<RefreshButton onClick={() => {
        setRevision(n => n + 1)
        refresh()
      }} />} />
      <Tabs defaultValue="tasks">
        <TabsList className="mb-5">
          {tabs.map(({ id, title, icon: Icon }) => (
            <TabsTrigger key={id} value={id}>
              <Icon className="size-4" />{title}
              {id === 'review' && !!count && <Badge tone="warning">{count}</Badge>}
            </TabsTrigger>
          ))}
        </TabsList>
        {tabs.map(({ id, panel: Panel }) => (
          <TabsContent key={id} value={id}><Panel revision={revision} /></TabsContent>
        ))}
      </Tabs>
    </>
  )
}
