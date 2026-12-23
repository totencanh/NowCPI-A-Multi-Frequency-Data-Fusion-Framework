import type { ReactNode } from 'react'
import { Icon } from '@iconify/react'

interface ChartCardProps {
  title: string
  subtitle?: string
  icon?: string
  actions?: ReactNode
  children: ReactNode
  className?: string
  note?: string
}

export function ChartCard({
  title,
  subtitle,
  icon,
  actions,
  children,
  className = '',
  note,
}: ChartCardProps) {
  return (
    <section className={`ktxh-card p-4 flex flex-col ${className}`}>
      <div className="flex items-start justify-between gap-3 pb-3 border-b border-[#E3EAF5]">
        <div className="flex items-start gap-2 min-w-0">
          {icon && (
            <span className="mt-0.5 text-[#1E5AA8] shrink-0">
              <Icon icon={icon} className="w-4 h-4" />
            </span>
          )}
          <div className="min-w-0">
            <h3 className="text-sm font-bold text-[#1F2A44] leading-snug">{title}</h3>
            {subtitle && <p className="text-xs text-gray-500 mt-0.5">{subtitle}</p>}
          </div>
        </div>
        {actions && <div className="flex items-center gap-2 shrink-0">{actions}</div>}
      </div>

      <div className="pt-3 flex-1 min-h-0">{children}</div>

      {note && (
        <div className="mt-2 pt-2 border-t border-[#E3EAF5] flex items-center gap-1.5 text-[11px] text-gray-500">
          <Icon icon="mdi:information-outline" className="w-3.5 h-3.5 text-[#1E5AA8] shrink-0" />
          <span>{note}</span>
        </div>
      )}
    </section>
  )
}
