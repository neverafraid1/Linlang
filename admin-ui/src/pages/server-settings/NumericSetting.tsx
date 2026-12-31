import { Field, NumericInput } from '../../components/ui/input'
import { numericSettings, type NumericSettingKey } from './serverSettingsLogic'
import type { SettingsEditor } from './useServerSettingsDraft'

export function NumericSetting({ editor, name, hint, disabled }: {
  editor: SettingsEditor
  name: NumericSettingKey
  hint?: string
  disabled?: boolean
}) {
  const { label, min, max } = numericSettings[name]
  return (
    <Field label={label} hint={hint}>
      <NumericInput
        aria-label={label}
        min={min}
        max={max}
        disabled={disabled}
        value={editor.numbers.values[name]}
        onDraftChange={raw => editor.updateNumber(name, raw)}
      />
    </Field>
  )
}
