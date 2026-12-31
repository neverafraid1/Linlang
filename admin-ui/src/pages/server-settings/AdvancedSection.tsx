import { Database, Gauge } from 'lucide-react'
import { SectionCard } from '../../components/ui/primitives'
import type { SettingsEditor } from './useServerSettingsDraft'
import { NumericSetting } from './NumericSetting'

export function AdvancedSection({ editor }: { editor: SettingsEditor }) {
  const { merged } = editor
  return (
    <>
      <SectionCard title="并发控制" icon={<Gauge className="h-4 w-4" />}>
        <p className="mb-4 text-xs text-ink-muted">
          以下并发参数保存后立即生效，无需重启；请结合主机 CPU 核数、内存与硬解会话上限合理调整。
        </p>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
          <NumericSetting editor={editor} name="MaxConcurrentTranscodes" hint="默认 5 路，范围 1–256；超出上限的新转码请求将等待或拒绝" />
          <NumericSetting editor={editor} name="ImageRenderConcurrency" hint="控制冷门海报/剧照实时解码缩放的并发通道（范围 1–32，多核高并发可调至 4–8）" />
          <NumericSetting editor={editor} name="ItemDtoConcurrency" hint="限制大列表 / 含 MediaStreams 条目序列化的并发数（范围 1–64）" />
          <NumericSetting editor={editor} name="PasswordVerificationConcurrency" hint="限制 Argon2 登录校验并发以保护主业务响应（范围 1–32）" />
        </div>
      </SectionCard>

      <SectionCard title="缓存与数据库连接池" icon={<Database className="h-4 w-4" />}>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
          <NumericSetting editor={editor} name="ItemDetailCacheLimit" hint="单实例 L1 热门条目详情缓存上限（默认 1024，范围 256–65536，实时生效）" />
          <NumericSetting
            editor={editor}
            name="DatabaseMaxConnections"
            disabled={merged.DatabaseMaxConnectionsEnvOverride === true}
            hint={
              merged.DatabaseMaxConnectionsEnvOverride
                ? `当前由环境变量 DATABASE_MAX_CONNECTIONS 覆盖（生效值 ${merged.ActiveDatabaseMaxConnections ?? 20}），移除环境变量后此处配置才生效`
                : `当前生效值 ${merged.ActiveDatabaseMaxConnections ?? 20}；修改后重启服务器生效（范围 2–200，请确保 PG max_connections 留有余量）`
            }
          />
        </div>
      </SectionCard>
    </>
  )
}
