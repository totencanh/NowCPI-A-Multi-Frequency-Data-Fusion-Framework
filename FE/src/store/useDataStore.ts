import { create } from 'zustand'
import {
  cpiComponents as fallbackComponents,
  iipMonthly as fallbackIip,
  marketDaily as fallbackMarketDaily,
  monthlyOverview as fallbackMonthlyOverview,
  nowcastBundle as fallbackNowcastBundle,
} from '../data'
import type {
  CpiComponentRow,
  IipMonthlyRow,
  MarketDailyRow,
  MonthlyOverviewRow,
  NowcastBundle,
} from '../types/nowcpi'

interface LiveGoldResponse {
  ok: boolean
  monthlyOverview?: MonthlyOverviewRow[]
  cpiComponents?: CpiComponentRow[]
  marketDaily?: MarketDailyRow[]
  iipMonthly?: IipMonthlyRow[]
  nowcastBundle?: NowcastBundle
  error?: string
  hint?: string
}

interface DataStoreState {
  monthlyOverview: MonthlyOverviewRow[]
  cpiComponents: CpiComponentRow[]
  marketDaily: MarketDailyRow[]
  iipMonthly: IipMonthlyRow[]
  nowcastBundle: NowcastBundle
  sourceMode: 'trino_delta_gold' | 'local_snapshot'
  loading: boolean
  lastSyncedAt: string | null
  lastError: string | null
  fetchLiveGold: (silent?: boolean) => Promise<{ ok: boolean; error?: string; hint?: string }>
}

export const useDataStore = create<DataStoreState>((set) => ({
  monthlyOverview: fallbackMonthlyOverview,
  cpiComponents: fallbackComponents,
  marketDaily: fallbackMarketDaily,
  iipMonthly: fallbackIip,
  nowcastBundle: fallbackNowcastBundle,
  sourceMode:
    fallbackNowcastBundle.dataSourceMode === 'trino_delta_gold'
      ? 'trino_delta_gold'
      : 'local_snapshot',
  loading: false,
  lastSyncedAt: null,
  lastError: null,

  fetchLiveGold: async () => {
    set({ loading: true, lastError: null })
    try {
      const resp = await fetch('/api/gold/live')
      const data = (await resp.json()) as LiveGoldResponse
      if (!resp.ok || !data.ok || !data.monthlyOverview || !data.nowcastBundle) {
        set({
          loading: false,
          sourceMode: 'local_snapshot',
          lastError: data.error ?? 'Trino chưa phản hồi',
        })
        return { ok: false, error: data.error, hint: data.hint }
      }

      set({
        monthlyOverview: data.monthlyOverview,
        cpiComponents: data.cpiComponents ?? fallbackComponents,
        marketDaily: data.marketDaily ?? fallbackMarketDaily,
        iipMonthly: data.iipMonthly ?? fallbackIip,
        nowcastBundle: data.nowcastBundle,
        sourceMode: 'trino_delta_gold',
        loading: false,
        lastSyncedAt: new Date().toISOString(),
        lastError: null,
      })
      return { ok: true }
    } catch (err) {
      const msg = err instanceof Error ? err.message : 'Không gọi được /api/gold/live'
      set({ loading: false, sourceMode: 'local_snapshot', lastError: msg })
      return { ok: false, error: msg }
    }
  },
}))
