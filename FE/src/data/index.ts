import monthlyOverviewRaw from './monthlyOverview.json'
import cpiComponentsRaw from './cpiComponents.json'
import marketDailyRaw from './marketDaily.json'
import iipMonthlyRaw from './iipMonthly.json'
import nowcastBundleRaw from './nowcastBundle.json'
import type {
  CpiComponentRow,
  IipMonthlyRow,
  MarketDailyRow,
  MonthlyOverviewRow,
  NowcastBundle,
} from '../types/nowcpi'

export const monthlyOverview = monthlyOverviewRaw as MonthlyOverviewRow[]
export const cpiComponents = cpiComponentsRaw as CpiComponentRow[]
export const marketDaily = marketDailyRaw as MarketDailyRow[]
export const iipMonthly = iipMonthlyRaw as IipMonthlyRow[]
export const nowcastBundle = nowcastBundleRaw as NowcastBundle

export const cpiMonths = monthlyOverview.filter((r) => r.cpiIndex !== null)
export const latestCpiRow = cpiMonths[cpiMonths.length - 1]
export const latestIipRow = iipMonthly[iipMonthly.length - 1]

export const latestDailyBrent = [...marketDaily].reverse().find((r) => r.brent !== null)
export const latestDailyFx = [...marketDaily].reverse().find((r) => r.fx !== null)
export const latestDailyE10 = [...marketDaily].reverse().find((r) => r.e10 !== null)
export const latestDailyRon95 = [...marketDaily].reverse().find((r) => r.ron95 !== null)

export const componentMonths = Array.from(new Set(cpiComponents.map((r) => r.month))).sort()
export const marketMonths = monthlyOverview
  .filter((r) => r.brentCount > 0 || r.fxCount > 0 || r.ron95Count > 0 || r.e10Count > 0)
  .map((r) => r.month)
