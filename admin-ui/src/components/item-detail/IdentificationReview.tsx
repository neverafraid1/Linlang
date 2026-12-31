import type { identificationReview } from '../../lib/identification'

export function identificationConfirmation(review: ReturnType<typeof identificationReview>) {
  return {
    title: review.locked ? '识别预览 · 已锁定' : '核对识别结果',
    readOnly: review.locked,
    confirmLabel: '确认并刮削',
    description: (
      <span className="mt-4 block space-y-2.5">
        {review.rows.map(([label, value]) => (
          <span key={label} className="grid grid-cols-[4.5rem_1fr] gap-2">
            <span className="text-ink-faint">{label}</span>
            <span className="font-medium text-ink [overflow-wrap:anywhere]">{value}</span>
          </span>
        ))}
        <span className="block border-t border-line pt-3 leading-relaxed">
          {review.locked
            ? '此条目已锁定，请解除锁定后再识别。'
            : `${review.scope}随后在后台刷新标题、年份、简介及演职人员等资料，最终内容以刷新结果为准。`}
        </span>
      </span>
    ),
  }
}
