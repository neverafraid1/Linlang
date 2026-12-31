import { KeyRound } from 'lucide-react'
import { Button } from '../../components/ui/button'
import { Field, Input } from '../../components/ui/input'
import { Badge, SectionCard } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import type { CredentialKey, SettingsEditor } from './useServerSettingsDraft'

function CredentialField({
  label,
  configured,
  value,
  placeholder,
  hint,
  autoComplete = 'off',
  disabled,
  onChange,
  onClear,
}: {
  label: string
  configured?: boolean
  value: string
  placeholder: string
  hint?: string
  autoComplete?: string
  disabled?: boolean
  onChange: (value: string) => void
  onClear: () => void
}) {
  return (
    <div className="space-y-1.5">
      <div className="flex items-center justify-between gap-2">
        <label className="text-[13px] font-medium text-ink">{label}</label>
        <div className="flex items-center gap-2">
          <Badge tone={configured ? 'success' : 'neutral'}>
            {configured ? '已配置' : '未配置'}
          </Badge>
          {configured && (
            <Button variant="link" size="sm" disabled={disabled} onClick={onClear}>
              清除
            </Button>
          )}
        </div>
      </div>
      <Input
        type="password"
        value={value}
        onChange={event => onChange(event.target.value)}
        placeholder={configured ? '输入新值以替换' : placeholder}
        autoComplete={autoComplete}
      />
      {hint && <p className="text-xs leading-snug text-ink-faint">{hint}</p>}
    </div>
  )
}

export function ProviderCredentialsSection({ editor }: { editor: SettingsEditor }) {
  const { merged, saving, credentials, update, updateCredential, clearProviderKey,
    metadataLanguages, metadataCountries } = editor

  function credentialProps(key: CredentialKey, clearLabel: string) {
    return {
      configured: merged[`${key}Configured`],
      value: credentials[key] ?? '',
      disabled: saving,
      onChange: (value: string) => updateCredential(key, value),
      onClear: () => void clearProviderKey(key, clearLabel),
    }
  }

  return (
    <>
      <SectionCard title="元数据提供方" icon={<KeyRound className="h-4 w-4" />}>
        <div className="space-y-4">
          <CredentialField
            label="TheMovieDb API Key"
            placeholder="TMDB API Key"
            {...credentialProps('TmdbApiKey', 'TMDB')}
          />

          <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
            <CredentialField
              label="TheTVDB API Key"
              placeholder="TVDB API Key"
              {...credentialProps('TvdbApiKey', 'TVDB')}
            />
            <CredentialField
              label="fanart.tv API Key"
              placeholder="fanart.tv API Key"
              {...credentialProps('FanartApiKey', 'fanart.tv')}
            />
          </div>

          <CredentialField
            label="Bangumi Access Token（可选）"
            placeholder="留空也可刮削公开动漫，填写可提升限额"
            hint="Bangumi（bgm.tv）无需填写 Token 即可刮削公开动漫；如需启用，可在「媒体库 → 设置」中按媒体库勾选 Bangumi。"
            {...credentialProps('BangumiAccessToken', 'Bangumi')}
          />
        </div>
      </SectionCard>

      <SectionCard title="默认语言与地区">
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
          <Field label="首选语言">
            <Select
              value={merged.PreferredMetadataLanguage || 'zh-CN'}
              onValueChange={value => update('PreferredMetadataLanguage', value)}
              disabled={saving}
              options={metadataLanguages.map(option => ({ value: option.Value, label: option.Name }))}
            />
          </Field>
          <Field label="国家 / 地区">
            <Select
              value={merged.MetadataCountryCode || 'US'}
              onValueChange={value => update('MetadataCountryCode', value)}
              disabled={saving}
              options={metadataCountries.map(country => ({
                value: country.Name,
                label: country.DisplayName || country.EnglishName || country.Name,
              }))}
            />
          </Field>
        </div>
      </SectionCard>

      <SectionCard title="OpenSubtitles">
        <div className="space-y-4">
          <CredentialField
            label="API Key"
            placeholder="OpenSubtitles API Key"
            {...credentialProps('OpenSubtitlesApiKey', 'OpenSubtitles API Key')}
          />
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
            <Field label="用户名">
              <Input
                value={merged.OpenSubtitlesUsername ?? ''}
                onChange={event => update('OpenSubtitlesUsername', event.target.value)}
                autoComplete="username"
              />
            </Field>
            <CredentialField
              label="密码"
              placeholder="密码"
              autoComplete="new-password"
              {...credentialProps('OpenSubtitlesPassword', 'OpenSubtitles 密码')}
            />
          </div>
        </div>
      </SectionCard>

      <SectionCard title="元数据代理">
        <Field label="HTTP 代理" hint="仅用于元数据和字幕，媒体流直连">
          <Input
            value={merged.HttpProxy ?? ''}
            onChange={event => update('HttpProxy', event.target.value)}
            placeholder="http://127.0.0.1:7890"
            className="font-mono text-xs"
          />
        </Field>
      </SectionCard>
    </>
  )
}
