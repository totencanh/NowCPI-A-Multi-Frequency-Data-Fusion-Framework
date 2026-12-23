import { useEffect } from 'react'
import { NavLink, Outlet, useLocation } from 'react-router-dom'
import { Icon } from '@iconify/react'
import { toast } from 'sonner'
import { useDashboardStore } from '../store/useDashboardStore'
import { useDataStore } from '../store/useDataStore'
import { fmtInt, fmtMonthVi, fmtNum, fmtPct, fmtUtcDateTime } from '../utils/format'

const NAV_ITEMS = [
  {
    to: '/',
    label: 'Tổng quan Lạm phát',
    shortDesc: 'Headline CPI & Xu hướng',
    icon: 'mdi:chart-line',
  },
  {
    to: '/components',
    label: 'Nhóm hàng CPI (COICOP)',
    shortDesc: '12 nhóm hàng & Heatmap',
    icon: 'mdi:view-grid-outline',
  },
  {
    to: '/market',
    label: 'Tín hiệu Thị trường',
    shortDesc: 'Brent, USD/VND, Xăng dầu',
    icon: 'mdi:finance',
  },
  {
    to: '/iip',
    label: 'Sản xuất Công nghiệp',
    shortDesc: 'NSO IIP Index & YoY',
    icon: 'mdi:factory',
  },
  {
    to: '/nowcast',
    label: 'Dự báo nhanh (Nowcast)',
    shortDesc: 'Ridge Đa nguồn & Cutoff PIT',
    icon: 'mdi:radar',
  },
  {
    to: '/governance',
    label: 'Mô hình & Sức khỏe Pipeline',
    shortDesc: 'Backtest, Freshness & SLO',
    icon: 'mdi:shield-check-outline',
  },
]

export function Layout() {
  const { sidebarOpen, toggleSidebar } = useDashboardStore()
  const {
    monthlyOverview,
    marketDaily,
    iipMonthly,
    nowcastBundle,
    sourceMode,
    loading: syncingGold,
    fetchLiveGold,
  } = useDataStore()
  const location = useLocation()
  const nc = nowcastBundle.currentNowcast
  const pm = nowcastBundle.pipelineMetrics
  const isLiveGold = sourceMode === 'trino_delta_gold'

  const cpiRows = monthlyOverview.filter((r) => r.cpiIndex !== null)
  const latestCpiRow = cpiRows[cpiRows.length - 1]
  const latestIipRow = iipMonthly[iipMonthly.length - 1]
  const latestDailyBrent = [...marketDaily].reverse().find((r) => r.brent !== null)
  const latestDailyFx = [...marketDaily].reverse().find((r) => r.fx !== null)
  const latestDailyE10 = [...marketDaily].reverse().find((r) => r.e10 !== null)

  // Automatically pull fresh data directly from Trino delta.gold.* on every page open / F5 reload
  useEffect(() => {
    void fetchLiveGold(true)
  }, [fetchLiveGold])

  async function handleSyncFromTrinoGold() {
    const loadingId = toast.loading('Đang truy vấn trực tiếp lớp Gold (delta.gold.*) qua Trino localhost:8080...')
    const res = await fetchLiveGold(false)
    toast.dismiss(loadingId)
    if (!res.ok) {
      toast.error(res.hint ?? 'Không thể kết nối Trino (localhost:8080)', {
        description: res.error,
        duration: 7000,
      })
    } else {
      toast.success('Đã nạp trực tiếp dữ liệu mới nhất từ Trino delta.gold.*!')
    }
  }

  const tickerItems = [
    {
      icon: 'mdi:trending-up',
      label: `CPI Tổng thể (${fmtMonthVi(latestCpiRow?.month)})`,
      value: `MoM ${fmtPct(latestCpiRow?.cpiMom)} · YoY ${fmtPct(latestCpiRow?.cpiYoy)}`,
    },
    {
      icon: 'mdi:radar',
      label: `Nowcast ${fmtMonthVi(nc.target_month)}`,
      value: `${fmtPct(nc.nowcast_mom_percent)} (KTC 90%: ${fmtPct(nc.prediction_interval_lower_mom_percent)} → ${fmtPct(nc.prediction_interval_upper_mom_percent)})`,
    },
    {
      icon: 'mdi:oil',
      label: `Dầu Brent (${latestDailyBrent?.date})`,
      value: `${fmtNum(latestDailyBrent?.brent)} USD/thùng`,
    },
    {
      icon: 'mdi:currency-usd',
      label: `Tỷ giá USD/VND (${latestDailyFx?.date})`,
      value: `${fmtInt(latestDailyFx?.fx)} VND`,
    },
    {
      icon: 'mdi:gas-station',
      label: `Xăng E10 RON95 (${latestDailyE10?.date})`,
      value: `${fmtInt(latestDailyE10?.e10)} VND/lít`,
    },
    {
      icon: 'mdi:factory',
      label: `IIP Việt Nam (${fmtMonthVi(latestIipRow?.month)})`,
      value: `Chỉ số ${fmtNum(latestIipRow?.index)}`,
    },
    {
      icon: 'mdi:check-decagram',
      label: 'Lakehouse Freshness SLO',
      value: `${pm.metric_slo_attainment.freshness.passed_sources}/${pm.metric_slo_attainment.freshness.measured_sources} nguồn đạt (${pm.metric_slo_attainment.silver_integrity.passed_checks}/${pm.metric_slo_attainment.silver_integrity.measured_checks} Silver QC)`,
    },
  ]

  const activeNav = NAV_ITEMS.find((n) => n.to === location.pathname) ?? NAV_ITEMS[0]

  return (
    <div className="min-h-screen flex flex-col">
      {/* Header — KTXH blue-900 (#1E3A8A) */}
      <header className="bg-blue-900 text-white shadow-md sticky top-0 z-30">
        <div className="px-4 h-14 flex items-center justify-between gap-3">
          <div className="flex items-center gap-3 min-w-0">
            <button
              type="button"
              onClick={toggleSidebar}
              className="p-1.5 rounded-lg hover:bg-white/10 transition-colors cursor-pointer"
              aria-label="Ẩn/hiện menu điều hướng"
            >
              <Icon icon={sidebarOpen ? 'mdi:menu-open' : 'mdi:menu'} className="w-5 h-5" />
            </button>
            <div className="w-8 h-8 rounded-lg bg-white/15 border border-white/25 flex items-center justify-center shrink-0">
              <Icon icon="mdi:chart-areaspline" className="w-5 h-5 text-orange-200" />
            </div>
            <div className="min-w-0">
              <h1 className="text-sm sm:text-base font-bold tracking-tight truncate">
                NowCPI — HỆ THỐNG GIÁM SÁT LẠM PHÁT & DỰ BÁO NHANH CPI VIỆT NAM
              </h1>
              <p className="text-[11px] text-blue-200 truncate hidden sm:block">
                Streaming Lakehouse đa tần suất · Nguồn dữ liệu thực tế từ tầng Gold & Mô hình Full Multi-source Ridge
              </p>
            </div>
          </div>

          <div className="flex items-center gap-2 shrink-0">
            <div className="hidden lg:flex items-center gap-1.5 px-2.5 py-1 rounded-md bg-white/10 border border-white/15 text-xs">
              <Icon icon="mdi:clock-check-outline" className="w-4 h-4 text-orange-200" />
              <span className="text-blue-100">Cutoff:</span>
              <span className="font-semibold">{fmtUtcDateTime(nc.cutoff_at_utc)}</span>
            </div>

            <button
              type="button"
              disabled={syncingGold}
              onClick={handleSyncFromTrinoGold}
              className="inline-flex items-center gap-1.5 px-2.5 py-1.5 rounded-md bg-[#1488DB] hover:bg-[#1073BA] disabled:opacity-60 text-white text-xs font-medium transition-colors cursor-pointer"
            >
              <Icon icon={syncingGold ? 'mdi:loading' : 'mdi:database-sync'} className={`w-4 h-4 ${syncingGold ? 'animate-spin' : ''}`} />
              <span className="hidden md:inline">
                {syncingGold ? 'Đang kéo Gold...' : 'Đồng bộ lớp Gold (Trino)'}
              </span>
            </button>

            <button
              type="button"
              onClick={() => toast.success('Chế độ Prototype Demo — phiên làm việc vẫn đang hoạt động')}
              className="inline-flex items-center gap-1.5 px-2.5 py-1.5 rounded-md bg-red-600 hover:bg-red-700 text-white text-xs font-medium transition-colors cursor-pointer"
            >
              <Icon icon="mdi:logout" className="w-4 h-4" />
              <span className="hidden sm:inline">Đăng xuất</span>
            </button>
          </div>
        </div>

        {/* Ticker Bar — KTXH orange-200 (#FED7AA) */}
        <div className="bg-orange-200 text-[#1F2A44] border-y border-orange-300/80 overflow-hidden py-1.5">
          <div className="ktxh-marquee">
            {[...tickerItems, ...tickerItems].map((item, idx) => (
              <div
                key={idx}
                className="inline-flex items-center gap-1.5 px-5 text-xs whitespace-nowrap border-r border-orange-400/40"
              >
                <Icon icon={item.icon} className="w-3.5 h-3.5 text-[#1E3A8A] shrink-0" />
                <span className="font-semibold text-[#273245]">{item.label}:</span>
                <span className="font-bold text-[#1E3A8A]">{item.value}</span>
              </div>
            ))}
          </div>
        </div>
      </header>

      {/* Body: Sidebar + Main Content */}
      <div className="flex-1 flex min-h-0">
        {sidebarOpen && (
          <aside className="w-64 shrink-0 bg-white border-r border-[#D7E1F1] flex flex-col justify-between shadow-sm">
            <div className="p-3">
              <div className="px-2 pb-2 mb-2 border-b border-[#E3EAF5] flex items-center justify-between">
                <span className="text-[11px] font-bold uppercase tracking-wider text-gray-500">
                  Phân hệ Dashboard (6 màn hình)
                </span>
                <span className="text-[10px] font-semibold px-1.5 py-0.5 rounded bg-blue-50 text-[#1E5AA8]">
                  VNM
                </span>
              </div>

              <nav className="space-y-1">
                {NAV_ITEMS.map((item) => (
                  <NavLink
                    key={item.to}
                    to={item.to}
                    end={item.to === '/'}
                    className={({ isActive }) =>
                      `group flex items-start gap-2.5 px-3 py-2.5 rounded-r-lg transition-all text-left ${
                        isActive
                          ? 'bg-blue-50 border-l-4 border-blue-600 text-blue-700 font-semibold'
                          : 'border-l-4 border-transparent text-[#273245] hover:bg-gray-50 hover:text-[#1E5AA8]'
                      }`
                    }
                  >
                    <Icon icon={item.icon} className="w-5 h-5 mt-0.5 shrink-0" />
                    <div className="min-w-0">
                      <div className="text-xs leading-snug truncate">{item.label}</div>
                      <div className="text-[11px] text-gray-500 font-normal truncate">
                        {item.shortDesc}
                      </div>
                    </div>
                  </NavLink>
                ))}
              </nav>
            </div>

            {/* Sidebar Bottom Summary Box */}
            <div className="p-3 m-3 rounded-xl bg-[#F5F8FD] border border-[#D7E1F1] space-y-2">
              <div className="flex items-center justify-between">
                <span className="text-[11px] font-bold text-[#1F2A44] flex items-center gap-1">
                  <Icon icon="mdi:database-check-outline" className="w-4 h-4 text-[#16A34A]" />
                  Kiến trúc Lakehouse
                </span>
                <span className="w-2 h-2 rounded-full bg-[#16A34A]" />
              </div>
              <div className="text-[11px] text-gray-600 space-y-1">
                <div className="flex justify-between">
                  <span>Mô hình chính:</span>
                  <span className="font-semibold text-[#1E5AA8]">Multi-source Ridge</span>
                </div>
                <div className="flex justify-between">
                  <span>Độ phủ hiện tại:</span>
                  <span className="font-semibold text-[#16A34A]">
                    {fmtNum(nc.multisource_current_feature_coverage_pct, 0)}% (5/5 nguồn)
                  </span>
                </div>
                <div className="flex justify-between">
                  <span>Tháng mục tiêu:</span>
                  <span className="font-semibold text-[#1F2A44]">{fmtMonthVi(nc.target_month)}</span>
                </div>
                <div className="flex justify-between">
                  <span>Chu kỳ Airflow:</span>
                  <span className="font-medium">08:00 hằng ngày</span>
                </div>
              </div>
            </div>
          </aside>
        )}

        {/* Main Panel */}
        <main className="flex-1 min-w-0 p-4 md:p-5 overflow-x-hidden">
          <div className="max-w-[1600px] mx-auto space-y-4">
            {/* Breadcrumb / Page Context Strip */}
            <div className="flex items-center justify-between flex-wrap gap-2">
              <div className="flex items-center gap-2 text-xs text-gray-500">
                <Icon icon="mdi:home-outline" className="w-4 h-4 text-[#1E5AA8]" />
                <span>NowCPI</span>
                <Icon icon="mdi:chevron-right" className="w-3.5 h-3.5" />
                <span className="font-semibold text-[#1F2A44]">{activeNav.label}</span>
              </div>
              <div className="text-[11px] text-gray-500 flex items-center gap-2">
                <span
                  className={`inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded border font-medium ${
                    isLiveGold
                      ? 'bg-green-50 border-green-200 text-green-800'
                      : 'bg-amber-50 border-amber-200 text-amber-800'
                  }`}
                >
                  <Icon
                    icon={isLiveGold ? 'mdi:check-decagram' : 'mdi:database-alert-outline'}
                    className="w-3.5 h-3.5"
                  />
                  {isLiveGold
                    ? 'Nguồn trực tiếp: Trino delta.gold.*'
                    : 'Trino đang tắt — đang hiển thị bản mô phỏng chuẩn Gold (bật Docker + bấm "Đồng bộ lớp Gold")'}
                </span>
              </div>
            </div>

            <Outlet />
          </div>
        </main>
      </div>

      {/* Footer — KTXH blue-900 (#1E3A8A) */}
      <footer className="bg-blue-900 text-blue-100 text-xs py-2.5 px-4 border-t border-blue-800">
        <div className="max-w-[1600px] mx-auto flex flex-col sm:flex-row items-center justify-between gap-2">
          <div>
            <span className="font-semibold text-white">NowCPI Dashboard Prototype</span> · Stack KTXH
            (React 19 · TypeScript · Tailwind CSS v4 · ECharts · Zustand · xlsx)
          </div>
          <div className="text-blue-200 text-[11px] text-center sm:text-right">
            Lưu ý: Chỉ số dự báo là ước lượng nghiên cứu theo mốc cắt thời gian (Point-in-Time), không thay thế công bố CPI chính thức của NSO.
          </div>
        </div>
      </footer>
    </div>
  )
}
