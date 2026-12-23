import type { ReactNode } from 'react'
import { Icon } from '@iconify/react'

interface KpiCardProps {
  title: string
  value: string
  subtitle?: string
  badge?: string
  badgeTone?: 'info' | 'success' | 'warning' | 'danger' | 'neutral'
  icon: string
  accentColor?: string
  footer?: ReactNode
}

const TONE_MAP = {
  info: 'bg-blue-50 text-blue-700 border-blue-200',
  success: 'bg-green-50 text-green-700 border-green-200',
  warning: 'bg-amber-50 text-amber-700 border-amber-200',
  danger: 'bg-red-50 text-red-700 border-red-200',
  neutral: 'bg-gray-100 text-gray-700 border-gray-200',
}

export function KpiCard({
  title,
  value,
  subtitle,
  badge,
  badgeTone = 'info',
  icon,
  accentColor = '#1E5AA8',
  footer,
}: KpiCardProps) {
  return (
    <div className="ktxh-card p-4 flex flex-col justify-between transition-shadow hover:shadow-md">
      <div className="flex items-start justify-between gap-2">
        <div className="min-w-0">
          <p className="text-xs font-semibold uppercase tracking-wide text-[#273245] opacity-80 truncate">
            {title}
          </p>
          <p className="mt-1.5 text-2xl font-bold text-[#1F2A44] leading-tight tracking-tight">
            {value}
          </p>
        </div>
        <div
          className="w-10 h-10 rounded-lg flex items-center justify-center shrink-0"
          style={{ backgroundColor: `${accentColor}15`, color: accentColor }}
        >
          <Icon icon={icon} className="w-5 h-5" />
        </div>
      </div>

      <div className="mt-3 flex items-center justify-between gap-2 flex-wrap">
        {subtitle && <span className="text-xs text-gray-500">{subtitle}</span>}
        {badge && (
          <span
            className={`inline-flex items-center px-2 py-0.5 rounded-full text-[11px] font-medium border ${TONE_MAP[badgeTone]}`}
          >
            {badge}
          </span>
        )}
      </div>

      {footer && <div className="mt-2.5 pt-2.5 border-t border-[#E3EAF5] text-xs">{footer}</div>}
    </div>
  )
}
