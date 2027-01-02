export interface DetailsLikeElement {
  tagName?: string
  open?: boolean
  parentElement: DetailsLikeElement | null
}

export interface InvalidFormControlElement extends DetailsLikeElement {
  focus?: () => void
  scrollIntoView?: (options?: ScrollIntoViewOptions) => void
  getAttribute?: (name: string) => string | null
}

export interface InvalidControlRevealResult {
  control: InvalidFormControlElement | null
  openedDetails: number
  label: string
}

/**
 * Opens all closed ancestor `<details>` elements containing an invalid form control
 * so native constraint validation inside collapsed sections cannot silently deadlock.
 */
export function revealInvalidFormControl(
  target: EventTarget | null,
  boundary?: DetailsLikeElement | null,
): InvalidControlRevealResult {
  if (!target || typeof target !== 'object' || !('parentElement' in target)) {
    return { control: null, openedDetails: 0, label: '' }
  }
  const control = target as unknown as InvalidFormControlElement
  let openedDetails = 0
  let node: DetailsLikeElement | null = control.parentElement
  while (node && node !== boundary) {
    if (node.tagName?.toUpperCase() === 'DETAILS' && !node.open) {
      node.open = true
      openedDetails += 1
    }
    node = node.parentElement
  }
  const label = control.getAttribute?.('aria-label')?.trim() ?? ''
  return { control, openedDetails, label }
}

export function invalidFormMessage(label: string, openedDetails: number): string {
  if (label && openedDetails > 0) {
    return `已自动展开折叠项，请检查并完善「${label}」等标红或必填字段后再保存`
  }
  if (label) {
    return `请检查并完善「${label}」等标红或必填字段后再保存`
  }
  return openedDetails > 0
    ? '已自动展开折叠项，请检查标红或必填字段后再保存'
    : '请检查表单中的标红或必填字段后再保存'
}
