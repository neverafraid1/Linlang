/**
 * Parses an integer input while the user is actively typing.
 * Returns `null` for empty, partial (e.g. `"-"`), non-integer, or out-of-range
 * intermediate drafts so backspace and multi-digit entry never snap back.
 */
export function parseLiveIntegerDraft(raw: string, min: number, max: number): number | null {
  const trimmed = raw.trim()
  if (!/^[+-]?\d+$/.test(trimmed)) return null
  const parsed = Number(trimmed)
  if (!Number.isSafeInteger(parsed) || parsed < min || parsed > max) return null
  return parsed
}

/** Blur uses exactly the same rules as editing. A missing value is never a policy choice. */
export function commitNumericDraft(
  raw: string, min: number, max: number, _legacyFallback?: number,
): number | null {
  return parseLiveIntegerDraft(raw, min, max)
}

export type NumericValidationResult =
  | { value: number; error: null }
  | { value: null; error: string }

export function validateNumericDraft(
  raw: string,
  min: number,
  max: number,
  label?: string,
): NumericValidationResult {
  const value = commitNumericDraft(raw, min, max)
  if (value !== null) return { value, error: null }
  const reason = `请输入 ${min} 到 ${max} 之间的整数`
  return { value: null, error: label ? `${label}：${reason}` : reason }
}

export interface NumericFieldSpec {
  readonly label: string
  readonly min: number
  readonly max: number
  readonly initial?: number
}

export interface ValidateNumericFieldsOptions {
  /**
   * When `true` (default), validates all resolved field values and emits `patch[key]`
   * only when `draft[key] !== undefined && value !== saved`.
   * When `false`, validates only keys present in `draft` (`draft[key] !== undefined`)
   * and includes every valid draft entry in `patch`.
   */
  sparse?: boolean
}

export interface ValidatedNumericFields<K extends string> {
  values: Record<K, string>
  errors: string[]
  fieldErrors: Partial<Record<K, string>>
  patch: Partial<Record<K, number>> | null
}

export function validateNumericFields<F extends Record<string, NumericFieldSpec>>(
  fields: F,
  baseline: Partial<Record<keyof F & string, number | null | undefined>>,
  draft: Partial<Record<keyof F & string, string | undefined>>,
  options?: ValidateNumericFieldsOptions,
): ValidatedNumericFields<keyof F & string> {
  type K = keyof F & string
  const sparse = options?.sparse ?? true
  const values = {} as Record<K, string>
  const patch: Partial<Record<K, number>> = {}
  const errors: string[] = []
  const fieldErrors: Partial<Record<K, string>> = {}

  for (const key of Object.keys(fields) as K[]) {
    const { label, min, max, initial = 0 } = fields[key]
    const saved = baseline[key] ?? initial
    const raw = draft[key]
    values[key] = raw ?? String(saved)
    if (!sparse && raw === undefined) continue
    const result = validateNumericDraft(values[key], min, max, label)
    if (result.value === null) {
      fieldErrors[key] = result.error
      errors.push(result.error)
      continue
    }
    if (raw !== undefined && (!sparse || result.value !== saved)) {
      patch[key] = result.value
    }
  }

  return {
    values,
    errors,
    fieldErrors,
    patch: errors.length ? null : patch,
  }
}
