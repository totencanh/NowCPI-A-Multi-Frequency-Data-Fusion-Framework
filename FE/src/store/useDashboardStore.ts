import { create } from 'zustand'

interface DashboardState {
  sidebarOpen: boolean
  overviewRange: '12m' | '24m' | '60m' | 'all'
  selectedComponentMonth: string
  selectedMarketMonth: string
  dailyRange: '90d' | '180d' | '365d' | 'all'
  iipRange: '24m' | '60m' | 'all'
  backtestWindow: string
  toggleSidebar: () => void
  setSidebarOpen: (open: boolean) => void
  setOverviewRange: (range: '12m' | '24m' | '60m' | 'all') => void
  setSelectedComponentMonth: (month: string) => void
  setSelectedMarketMonth: (month: string) => void
  setDailyRange: (range: '90d' | '180d' | '365d' | 'all') => void
  setIipRange: (range: '24m' | '60m' | 'all') => void
  setBacktestWindow: (w: string) => void
}

export const useDashboardStore = create<DashboardState>((set) => ({
  sidebarOpen: true,
  overviewRange: '24m',
  selectedComponentMonth: '2026-09',
  selectedMarketMonth: '2026-11',
  dailyRange: '180d',
  iipRange: '60m',
  backtestWindow: 'all_common_months',
  toggleSidebar: () => set((s) => ({ sidebarOpen: !s.sidebarOpen })),
  setSidebarOpen: (open) => set({ sidebarOpen: open }),
  setOverviewRange: (overviewRange) => set({ overviewRange }),
  setSelectedComponentMonth: (selectedComponentMonth) => set({ selectedComponentMonth }),
  setSelectedMarketMonth: (selectedMarketMonth) => set({ selectedMarketMonth }),
  setDailyRange: (dailyRange) => set({ dailyRange }),
  setIipRange: (iipRange) => set({ iipRange }),
  setBacktestWindow: (backtestWindow) => set({ backtestWindow }),
}))
