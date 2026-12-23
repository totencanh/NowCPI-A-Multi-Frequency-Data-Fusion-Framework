export function fmtNum(val: number | null | undefined, digits = 2): string {
  if (val === null || val === undefined || Number.isNaN(val)) return '—'
  return val.toLocaleString('vi-VN', {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  })
}

export function fmtInt(val: number | null | undefined): string {
  if (val === null || val === undefined || Number.isNaN(val)) return '—'
  return Math.round(val).toLocaleString('vi-VN')
}

export function fmtPct(val: number | null | undefined, digits = 2, signed = true): string {
  if (val === null || val === undefined || Number.isNaN(val)) return '—'
  const sign = signed && val > 0 ? '+' : ''
  return `${sign}${val.toLocaleString('vi-VN', {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  })}%`
}

export function fmtMonthVi(ym: string | null | undefined): string {
  if (!ym || ym.length < 7) return '—'
  const [y, m] = ym.split('-')
  return `T${m}/${y}`
}

export function fmtUtcDateTime(iso: string | null | undefined): string {
  if (!iso) return '—'
  try {
    const d = new Date(iso)
    return d.toLocaleString('vi-VN', {
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      timeZone: 'Asia/Ho_Chi_Minh',
    }) + ' (GMT+7)'
  } catch {
    return iso
  }
}

export const MODEL_DISPLAY_NAMES: Record<string, string> = {
  full_multisource_ridge: 'Full Multi-source Ridge (Chính)',
  ar_midas_ridge: 'AR-MIDAS Ridge',
  ar_midas_validation_blend: 'AR-MIDAS Validation Blend',
  ar_midas_validation_selected: 'AR-MIDAS Val-Selected',
  cpi_only_ridge: 'CPI-only Ridge',
  u_midas_brent_only: 'U-MIDAS (Chỉ Brent)',
  ar1_ols: 'AR(1) OLS',
  naive_last_cpi: 'Naïve (CPI tháng trước)',
}
