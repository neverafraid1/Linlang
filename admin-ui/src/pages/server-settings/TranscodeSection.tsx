import { Cpu, Gauge, Languages, RotateCcw } from 'lucide-react'
import {
  AUDIO_TRACK_OPTIONS,
  DEFAULT_PLAYBACK_TRACK_PREFERENCES,
  normalizePlaybackTrackPreferences,
  OrderedTrackTokenList,
  playbackTrackPreferencesEqual,
  SUBTITLE_MODE_OPTIONS,
  SUBTITLE_TRACK_OPTIONS,
} from '../../components/TrackPreferenceEditor'
import { Button } from '../../components/ui/button'
import { Field } from '../../components/ui/input'
import { SectionCard } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { SwitchRow } from '../../components/ui/switch'
import type { SettingsEditor } from './useServerSettingsDraft'

export function TranscodeSection({ editor, openAdvanced }: { editor: SettingsEditor; openAdvanced: () => void }) {
  const { merged, saving, update, updateTrackPreferences } = editor
  const hwValue = merged.HardwareAcceleration || (merged.EnableHardwareEncoding ? 'auto' : 'none')
  const trackPrefs = normalizePlaybackTrackPreferences(merged.PlaybackTrackPreferences)

  return (
    <>
      <SectionCard
        title="默认音轨与字幕偏好"
        icon={<Languages className="h-4 w-4" />}
        action={
          !playbackTrackPreferencesEqual(trackPrefs, DEFAULT_PLAYBACK_TRACK_PREFERENCES) ? (
            <Button
              type="button"
              variant="ghost"
              size="sm"
              disabled={saving}
              onClick={() =>
                updateTrackPreferences(() =>
                  normalizePlaybackTrackPreferences(DEFAULT_PLAYBACK_TRACK_PREFERENCES),
                )
              }
            >
              <RotateCcw className="h-3.5 w-3.5" />
              恢复默认
            </Button>
          ) : undefined
        }
      >
        <div className="space-y-5">
          <p className="text-xs text-ink-muted">
            作为全服默认的音轨与字幕自动匹配策略，按从上到下的优先级生效；单个用户可在用户偏好中按需覆盖。
          </p>

          <Field
            label="首选音轨语言优先级"
            hint="按顺序依次匹配视频音轨；列表为空时遵循容器默认音轨。"
          >
            <OrderedTrackTokenList
              value={trackPrefs.AudioLanguageOrder}
              onChange={order =>
                updateTrackPreferences(current => ({ ...current, AudioLanguageOrder: order }))
              }
              options={AUDIO_TRACK_OPTIONS}
              emptyHint="未设置音轨优先级，将遵循视频容器默认音轨"
              addPlaceholder="添加音轨语言..."
              disabled={saving}
            />
          </Field>

          <Field
            label="默认字幕模式"
            hint="控制播放器在未手动指定字幕时是否自动开启字幕。"
          >
            <Select
              value={trackPrefs.SubtitleMode}
              onValueChange={mode =>
                updateTrackPreferences(current => ({ ...current, SubtitleMode: mode }))
              }
              options={SUBTITLE_MODE_OPTIONS}
              disabled={saving}
            />
          </Field>

          <Field
            label="首选字幕语言优先级"
            hint="按顺序依次匹配可用字幕轨道；同语言优先级内结合下方格式偏好排序。"
          >
            <OrderedTrackTokenList
              value={trackPrefs.SubtitleLanguageOrder}
              onChange={order =>
                updateTrackPreferences(current => ({ ...current, SubtitleLanguageOrder: order }))
              }
              options={SUBTITLE_TRACK_OPTIONS}
              emptyHint="未设置字幕语言优先级"
              addPlaceholder="添加字幕语言..."
              disabled={saving}
            />
          </Field>

          <div className="border-t border-line pt-4">
            <SwitchRow
              label="外挂字幕优先"
              hint="同语言优先级内，优先选择本地外挂字幕（.ass/.srt）而非视频内嵌字幕"
              checked={trackPrefs.PreferExternalSubtitles}
              onCheckedChange={value =>
                updateTrackPreferences(current => ({ ...current, PreferExternalSubtitles: value }))
              }
              disabled={saving}
            />
            <SwitchRow
              label="特效 ASS/SSA 字幕优先"
              hint="同语言优先级内，优先选择 ASS/SSA 样式字幕而非普通 SRT/VTT"
              checked={trackPrefs.PreferAssSubtitles}
              onCheckedChange={value =>
                updateTrackPreferences(current => ({ ...current, PreferAssSubtitles: value }))
              }
              disabled={saving}
            />
            <SwitchRow
              label="文本字幕优先于图形字幕"
              hint="优先文本字幕，避开 PGS / VobSub 图形字幕以减少不必要的转码烧录"
              checked={trackPrefs.PreferTextSubtitles}
              onCheckedChange={value =>
                updateTrackPreferences(current => ({ ...current, PreferTextSubtitles: value }))
              }
              disabled={saving}
            />
          </div>
        </div>
      </SectionCard>

      <SectionCard title="转码" icon={<Cpu className="h-4 w-4" />}>
        <div className="space-y-5">
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
            <Field label="硬件加速" hint="需映射宿主机设备（如 /dev/dri）">
              <Select
                value={hwValue}
                onValueChange={value => update('HardwareAcceleration', value)}
                disabled={saving}
                options={[
                  { value: 'none', label: '关闭（软件编码）' },
                  { value: 'auto', label: '自动检测' },
                  { value: 'vaapi', label: 'VAAPI（Intel / AMD）' },
                  { value: 'qsv', label: 'Intel QSV' },
                  { value: 'nvenc', label: 'NVIDIA NVENC' },
                ]}
              />
            </Field>
            <Field
              label="并发转码限制"
              hint="已统一收纳至「高级设置」中的并发控制面板（默认 5 路，支持 1–256）"
            >
              <Button
                type="button"
                variant="secondary"
                size="sm"
                onClick={openAdvanced}
              >
                <Gauge className="h-3.5 w-3.5" />
                前往高级设置（当前 {merged.MaxConcurrentTranscodes ?? 5} 路）
              </Button>
            </Field>
          </div>

          <div className="border-t border-line pt-4 space-y-3">
            <SwitchRow
              label="硬解失败时自动回退软件转码"
              hint="默认关闭。开启后，仅当硬件转码进程在输出首个切片或首块数据前异常退出时，自动以软件转码单次重试（不影响全局硬件加速设置）；低功耗 NAS 建议保持关闭，避免 4K 软编打满 CPU。"
              checked={Boolean(merged.AllowHwTranscodeSoftwareFallback)}
              onCheckedChange={value => update('AllowHwTranscodeSoftwareFallback', value)}
            />
            <SwitchRow
              label="允许服务端实时提取内嵌字幕"
              hint="默认关闭。第三方原生播放器直连播放可自行读取内嵌字幕，无需开启；仅在浏览器播放或转码本地硬盘视频时按需开启。网盘挂载建议保持关闭，远程 .strm 始终禁用服务端抽取（外挂字幕不受影响）。"
              checked={Boolean(merged.EnableSubtitleExtraction)}
              onCheckedChange={value => update('EnableSubtitleExtraction', value)}
            />
            <SwitchRow
              label="允许服务端实时提取内嵌字体附件"
              hint="默认关闭。用于按需抽取本地 MKV 内嵌字体；使用网盘挂载时建议保持关闭，远程 .strm 始终禁用。"
              checked={Boolean(merged.EnableOnTheFlyAttachmentExtraction)}
              onCheckedChange={value => update('EnableOnTheFlyAttachmentExtraction', value)}
            />
          </div>
        </div>
      </SectionCard>
    </>
  )
}
