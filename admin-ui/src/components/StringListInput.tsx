import { Button } from './ui/button'
import { Input } from './ui/input'

// One controlled input per value. Punctuation is data, and deleting a row is explicit.
export function StringListInput({ label, values, onChange, disabled, placeholder, limit }: {
  label: string
  values: string[]
  onChange: (values: string[]) => void
  disabled?: boolean
  placeholder?: string
  limit?: number
}) {
  return (
    <div className="space-y-1.5">
      {values.map((value, index) => (
        <div key={index} className="flex items-center gap-1">
          <Input
            aria-label={`${label} ${index + 1}`}
            value={value}
            placeholder={placeholder}
            disabled={disabled}
            onChange={event => onChange(values.map((item, i) => i === index ? event.target.value : item))}
          />
          <Button
            size="sm"
            variant="ghost"
            aria-label={`移除${label} ${value || index + 1}`}
            disabled={disabled}
            onClick={() => onChange(values.filter((_, i) => i !== index))}
          >移除</Button>
        </div>
      ))}
      <Button
        size="sm"
        disabled={disabled || (limit !== undefined && values.length >= limit)}
        onClick={() => onChange([...values, ''])}
      >添加{label}</Button>
    </div>
  )
}
