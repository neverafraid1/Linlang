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

export function validateNumericDraft(raw: string, min: number, max: number) {
  const value = commitNumericDraft(raw, min, max)
  return value === null
    ? { value, error: `请输入 ${min} 到 ${max} 之间的整数` }
    : { value, error: null }
}
