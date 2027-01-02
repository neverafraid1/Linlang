import { useEffect, useRef, useState } from 'react'
import { Check, Copy, KeyRound, Plus } from 'lucide-react'
import { api, captureSession, type ApiKey } from '../api'
import { copyText } from '../clipboard'
import { useFeedback } from '../components/Feedback'
import { Button, DeleteIconButton } from '../components/ui/button'
import { AlertBanner, Card, EmptyState, LoadingState, PageHeader } from '../components/ui/primitives'
import { formatDateTime } from '../lib/format'
import { collectAllPages } from '../lib/pagination'

export default function ApiKeysPage() {
  const { confirm, prompt, toast } = useFeedback()
  const [keys, setKeys] = useState<ApiKey[]>([])
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(true)
  const sequence = useRef(0)
  const mounted = useRef(false)
  const [copiedKey, setCopiedKey] = useState<string | null>(null)
  const copyTimerRef = useRef<number | undefined>(undefined)

  function clearCopyTimer() {
    if (copyTimerRef.current !== undefined) {
      window.clearTimeout(copyTimerRef.current)
      copyTimerRef.current = undefined
    }
  }

  function clearKeys() {
    sequence.current++
    clearCopyTimer()
    setKeys([])
    setCopiedKey(null)
  }

  async function load() {
    clearKeys()
    const seq = sequence.current
    setLoading(true)
    setError('')
    try {
      const items = await collectAllPages((offset, limit) => {
        if (sequence.current !== seq) throw new Error('密钥请求已取消')
        return api.getApiKeys(offset, limit)
      }, 200)
      if (seq === sequence.current) setKeys(items.reverse())
    } catch (reason) {
      if (seq === sequence.current) setError(reason instanceof Error ? reason.message : '读取密钥失败')
    } finally {
      if (seq === sequence.current) setLoading(false)
    }
  }

  useEffect(() => {
    mounted.current = true
    const forbidden = () => {
      clearKeys()
      setError('权限已变化，请重新验证后再访问密钥')
      setLoading(false)
    }
    const visibility = () => {
      if (document.hidden) clearKeys()
      else void load()
    }
    visibility()
    window.addEventListener('linlang:forbidden', forbidden)
    document.addEventListener('visibilitychange', visibility)
    return () => {
      mounted.current = false
      sequence.current++
      clearCopyTimer()
      window.removeEventListener('linlang:forbidden', forbidden)
      document.removeEventListener('visibilitychange', visibility)
    }
  }, [])

  async function handleDelete(key: ApiKey) {
    const seq = sequence.current
    const sameSession = captureSession()
    const ok = await confirm({
      title: `撤销「${key.AppName || '未命名'}」密钥`,
      description: '撤销后使用该密钥的客户端将立即失去访问权限。',
      confirmLabel: '撤销',
      danger: true,
    })
    if (!ok || sequence.current !== seq || !sameSession()) return
    try {
      if (!Number.isSafeInteger(key.Id) || !key.Id || key.Id < 1) throw new Error('密钥缺少有效编号')
      await api.deleteApiKey(String(key.Id))
      if (!mounted.current || !sameSession()) return
      // A visibility refresh may have read the key before DELETE committed.
      sequence.current++
      clearCopyTimer()
      setCopiedKey(null)
      setKeys(current => current.filter(item => item.Id !== key.Id))
      if (!document.hidden) void load()
      toast.success('已撤销密钥')
    } catch (e) {
      if (mounted.current && sameSession()) toast.exception(e, '撤销失败')
    }
  }

  async function copyKey(token: string) {
    try {
      const seq = sequence.current
      if (!api.isLoggedIn()) return
      await copyText(token)
      if (!mounted.current || sequence.current !== seq) return
      clearCopyTimer()
      setCopiedKey(token)
      toast.success('已复制密钥')
      copyTimerRef.current = window.setTimeout(() => {
        copyTimerRef.current = undefined
        if (mounted.current) setCopiedKey(null)
      }, 1600)
    } catch {
      toast.error('复制失败')
    }
  }

  async function handleCreate() {
    const sameSession = captureSession()
    const name = await prompt({
      title: '新建 API 密钥',
      label: '应用名称',
      placeholder: '例如：Infuse、MoviePilot',
      confirmLabel: '创建',
    })
    if (!name || !mounted.current || !sameSession()) return
    try {
      await api.createApiKey(name)
      if (!mounted.current || !sameSession()) return
      toast.success('API 密钥已创建')
      if (!document.hidden) void load()
    } catch (err) {
      if (mounted.current && sameSession()) toast.exception(err, '创建失败')
    }
  }

  return (
    <div>
      <PageHeader
        title="API 密钥"
        count={keys.length}
        actions={
          <Button variant="primary" disabled={!!error || loading} onClick={() => void handleCreate()}>
            <Plus className="h-4 w-4" />
            新建密钥
          </Button>
        }
      />

      {error && <AlertBanner tone="error" action={<Button onClick={() => void load()}>重试</Button>}>{error}</AlertBanner>}

      {error ? null : loading ? (
        <LoadingState />
      ) : keys.length === 0 ? (
        <Card>
          <EmptyState
            icon={<KeyRound className="h-5 w-5" />}
            title="暂无 API 密钥"
            action={
              <Button variant="primary" size="sm" onClick={() => void handleCreate()}>
                <Plus className="h-3.5 w-3.5" />
                新建密钥
              </Button>
            }
          />
        </Card>
      ) : (
        <Card className="overflow-hidden">
          <div className="overflow-x-auto">
            <table className="w-full border-collapse text-left">
              <thead>
                <tr className="border-b border-line text-xs font-semibold text-ink-faint">
                  <th className="px-4 py-3">应用名称</th>
                  <th className="px-4 py-3">密钥</th>
                  <th className="px-4 py-3">创建时间</th>
                  <th className="px-4 py-3">最后使用</th>
                  <th className="px-4 py-3 w-12" />
                </tr>
              </thead>
              <tbody className="divide-y divide-line text-[13.5px]">
                {keys.map(k => (
                  <tr key={k.AccessToken} className="transition-colors hover:bg-subtle/60">
                    <td className="px-4 py-3 font-medium text-ink">{k.AppName || '-'}</td>
                    <td className="px-4 py-3">
                      <div className="flex items-center gap-2">
                        <code className="font-mono text-xs text-ink-muted">{k.AccessToken.slice(0, 16)}...</code>
                        <Button variant="ghost" size="icon-sm" title="复制" onClick={() => void copyKey(k.AccessToken)}>
                          {copiedKey === k.AccessToken ? (
                            <Check className="h-3.5 w-3.5 text-success" />
                          ) : (
                            <Copy className="h-3.5 w-3.5" />
                          )}
                        </Button>
                      </div>
                    </td>
                    <td className="px-4 py-3 text-xs text-ink-muted tabular-nums">{formatDateTime(k.DateCreated)}</td>
                    <td className="px-4 py-3 text-xs text-ink-muted tabular-nums">{formatDateTime(k.DateLastActivity)}</td>
                    <td className="px-4 py-3 text-right">
                      <DeleteIconButton title="撤销" onClick={() => void handleDelete(k)} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Card>
      )}
    </div>
  )
}
