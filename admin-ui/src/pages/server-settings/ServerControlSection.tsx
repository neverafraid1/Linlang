import { useState } from 'react'
import { Power, RotateCw } from 'lucide-react'
import { api } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { Button } from '../../components/ui/button'
import { SectionCard } from '../../components/ui/primitives'

export function ServerControlSection() {
  const { toast, confirm } = useFeedback()
  const [serverControlBusy, setServerControlBusy] = useState(false)

  async function runServerControl(action: 'restart' | 'shutdown') {
    const ok = await confirm({
      title: action === 'restart' ? '重启服务器' : '关闭服务器',
      description: action === 'restart' ? '服务将短暂中断并自动恢复。' : '关闭后服务将停止响应。',
      confirmLabel: action === 'restart' ? '重启' : '关闭',
      danger: action === 'shutdown',
    })
    if (!ok) return
    setServerControlBusy(true)
    try {
      if (action === 'restart') {
        await api.restartServer()
        toast.info('服务器正在重启')
      } else {
        await api.shutdownServer()
        toast.info('服务器正在关闭')
      }
    } catch (reason) {
      toast.exception(reason, '操作失败')
    } finally {
      setServerControlBusy(false)
    }
  }

  return (
    <SectionCard title="电源控制">
      <div className="flex flex-wrap gap-2">
        <Button
          variant="secondary"
          disabled={serverControlBusy}
          onClick={() => void runServerControl('restart')}
        >
          <RotateCw className="h-4 w-4" />
          重启服务器
        </Button>
        <Button
          variant="danger-subtle"
          disabled={serverControlBusy}
          onClick={() => void runServerControl('shutdown')}
        >
          <Power className="h-4 w-4" />
          关闭服务器
        </Button>
      </div>
    </SectionCard>
  )
}
