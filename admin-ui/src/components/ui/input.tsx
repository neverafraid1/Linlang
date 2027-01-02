import { useId, type InputHTMLAttributes, type ReactNode, type TextareaHTMLAttributes } from 'react'
import { validateNumericDraft } from '../../lib/numericInput'
import { cn } from '../../lib/utils'

const baseControl =
  'w-full rounded-lg border border-line-strong bg-surface dark:bg-subtle px-3 text-[13.5px] text-ink placeholder:text-ink-faint transition-colors ' +
  'hover:border-ink-faint/60 focus:border-accent focus:outline-none focus:ring-2 focus:ring-accent/25 ' +
  'disabled:opacity-50 disabled:cursor-not-allowed'

export function Input({ className, ...props }: InputHTMLAttributes<HTMLInputElement>) {
  return <input className={cn(baseControl, 'h-9', className)} {...props} />
}

type NumericInputProps = Omit<InputHTMLAttributes<HTMLInputElement>, 'type' | 'value' | 'onChange' | 'min' | 'max'> & {
  min: number
  max: number
  value: string
  onDraftChange: (raw: string) => void
}

export function NumericInput({
  value, min, max, onDraftChange, ...props
}: NumericInputProps) {
  const errorId = useId()
  const { error } = validateNumericDraft(value, min, max)

  return (
    <>
      <Input
        {...props}
        type="text"
        inputMode="numeric"
        min={min}
        max={max}
        value={value}
        aria-invalid={!!error}
        aria-describedby={error ? errorId : props['aria-describedby']}
        onChange={event => onDraftChange(event.target.value)}
      />
      {error && <p role="alert" id={errorId} className="mt-1 text-xs text-danger">{error}</p>}
    </>
  )
}

export function Textarea({ className, ...props }: TextareaHTMLAttributes<HTMLTextAreaElement>) {
  return <textarea className={cn(baseControl, 'min-h-[84px] py-2 leading-relaxed resize-y', className)} {...props} />
}

export function Field({
  label,
  hint,
  className,
  children,
}: {
  label?: string
  hint?: string
  className?: string
  children: ReactNode
}) {
  return (
    <div className={cn('space-y-1.5', className)}>
      {label && <label className="block text-[13px] font-medium text-ink">{label}</label>}
      {children}
      {hint && <p className="text-xs leading-snug text-ink-faint">{hint}</p>}
    </div>
  )
}
