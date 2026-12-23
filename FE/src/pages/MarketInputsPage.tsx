import { useMemo } from 'react'
import { Icon } from '@iconify/react'
import type { EChartsOption } from 'echarts'
import { useDataStore } from '../store/useDataStore'
import { useDashboardStore } from '../store/useDashboardStore'
import { KpiCard } from '../components/KpiCard'
import { ChartCard } from '../components/ChartCard'
import { EChartBox } from '../components/EChartBox'
import { GOVERNMENT_STYLE_COOL_PALETTE, THEME_COLORS } from '../constants/colors'
import { fmtInt, fmtMonthVi, fmtNum } from '../utils/format'
import { exportRowsToExcel } from '../utils/exportExcel'

const DAILY_RANGES: Array<{ key: '90d' | '180d' | '365d' | 'all'; label: string }> = [
  { key: '90d', label: '90 ngày' },
  { key: '180d', label: '180 ngày' },
  { key: '365d', label: '1 năm' },
  { key: 'all', label: 'Từ 2022' },
]

export function MarketInputsPage() {
  const { selectedMarketMonth, setSelectedMarketMonth, dailyRange, setDailyRange } =
    useDashboardStore()
  const { marketDaily, monthlyOverview } = useDataStore()

  const marketMonths = useMemo(
    () =>
      monthlyOverview
        .filter((r) => r.brentCount > 0 || r.fxCount > 0 || r.ron95Count > 0 || r.e10Count > 0)
        .map((r) => r.month),
    [monthlyOverview],
  )

  const activeMonth = marketMonths.includes(selectedMarketMonth)
    ? selectedMarketMonth
    : marketMonths[marketMonths.length - 1]

  const selectedMonthRow = useMemo(
    () => monthlyOverview.find((r) => r.month === activeMonth),
    [monthlyOverview, activeMonth],
  )

  const dailySlice = useMemo(() => {
    if (dailyRange === '90d') return marketDaily.slice(-90)
    if (dailyRange === '180d') return marketDaily.slice(-180)
    if (dailyRange === '365d') return marketDaily.slice(-365)
    return marketDaily
  }, [marketDaily, dailyRange])

  const brentOption: EChartsOption = useMemo(
    () => ({
      tooltip: {
        trigger: 'axis',
        valueFormatter: (v) => (v === null || v === undefined ? 'Không có giao dịch' : `${fmtNum(Number(v))} USD/bbl`),
      },
      grid: { left: 48, right: 16, top: 18, bottom: 32 },
      xAxis: {
        type: 'category',
        data: dailySlice.map((r) => r.date),
        axisLabel: { fontSize: 10 },
      },
      yAxis: {
        type: 'value',
        scale: true,
        axisLabel: { fontSize: 10, formatter: '${value}' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      series: [
        {
          name: 'Brent (USD/thùng)',
          type: 'line',
          showSymbol: false,
          connectNulls: false,
          lineStyle: { width: 2, color: GOVERNMENT_STYLE_COOL_PALETTE[0] },
          areaStyle: {
            color: {
              type: 'linear',
              x: 0,
              y: 0,
              x2: 0,
              y2: 1,
              colorStops: [
                { offset: 0, color: 'rgba(44, 125, 160, 0.25)' },
                { offset: 1, color: 'rgba(44, 125, 160, 0.02)' },
              ],
            },
          },
          data: dailySlice.map((r) => r.brent),
        },
      ],
    }),
    [dailySlice],
  )

  const fxOption: EChartsOption = useMemo(
    () => ({
      tooltip: {
        trigger: 'axis',
        valueFormatter: (v) => (v === null || v === undefined ? 'Không có dữ liệu' : `${fmtInt(Number(v))} VND`),
      },
      grid: { left: 56, right: 16, top: 18, bottom: 32 },
      xAxis: {
        type: 'category',
        data: dailySlice.map((r) => r.date),
        axisLabel: { fontSize: 10 },
      },
      yAxis: {
        type: 'value',
        scale: true,
        axisLabel: { fontSize: 10, formatter: (v: number) => v.toLocaleString('vi-VN') },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      series: [
        {
          name: 'USD/VND',
          type: 'line',
          showSymbol: false,
          connectNulls: false,
          lineStyle: { width: 2, color: THEME_COLORS.info },
          data: dailySlice.map((r) => r.fx),
        },
      ],
    }),
    [dailySlice],
  )

  const fuelOption: EChartsOption = useMemo(
    () => ({
      tooltip: {
        trigger: 'axis',
        valueFormatter: (v) => (v === null || v === undefined ? 'Trống (null)' : `${fmtInt(Number(v))} VND/lít`),
      },
      legend: {
        top: 0,
        right: 8,
        data: ['Xăng RON95 (VND/lít)', 'Xăng E10 RON95 (VND/lít)'],
        textStyle: { fontSize: 11 },
      },
      grid: { left: 56, right: 16, top: 32, bottom: 32 },
      xAxis: {
        type: 'category',
        data: dailySlice.map((r) => r.date),
        axisLabel: { fontSize: 10 },
      },
      yAxis: {
        type: 'value',
        scale: true,
        axisLabel: { fontSize: 10, formatter: (v: number) => v.toLocaleString('vi-VN') },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      series: [
        {
          name: 'Xăng RON95 (VND/lít)',
          type: 'line',
          step: 'end',
          showSymbol: false,
          connectNulls: false,
          lineStyle: { width: 2, color: THEME_COLORS.warningDeep },
          data: dailySlice.map((r) => r.ron95),
        },
        {
          name: 'Xăng E10 RON95 (VND/lít)',
          type: 'line',
          step: 'end',
          showSymbol: false,
          connectNulls: false,
          lineStyle: { width: 2, color: THEME_COLORS.teal },
          data: dailySlice.map((r) => r.e10),
        },
      ],
    }),
    [dailySlice],
  )

  const monthlySummaryTable = useMemo(
    () =>
      monthlyOverview
        .filter((r) => r.month >= '2025-01' && (r.brentCount > 0 || r.fxCount > 0 || r.e10Count > 0 || r.ron95Count > 0))
        .reverse(),
    [monthlyOverview],
  )

  return (
    <div className="space-y-4">
      {/* Page Header & Independent Monthly / Daily Filters */}
      <div className="ktxh-card p-4 flex flex-col xl:flex-row xl:items-center justify-between gap-3">
        <div>
          <h2 className="text-lg font-bold text-[#1F2A44]">
            Tín hiệu Thị trường Tần suất cao (Brent, USD/VND, Xăng dầu nội địa)
          </h2>
          <p className="text-xs text-gray-500 mt-0.5">
            Nguồn: <code className="text-[#1E5AA8]">gold_powerbi_market_daily</code> &amp;{' '}
            <code className="text-[#1E5AA8]">gold_powerbi_monthly_overview</code> · Tách bạch bộ lọc
            tháng (cho KPI &amp; bảng tổng hợp) và bộ lọc chuỗi ngày (cho 3 biểu đồ thời gian).
          </p>
        </div>

        <div className="flex items-center gap-3 flex-wrap">
          <label className="text-xs font-semibold text-[#273245] flex items-center gap-1.5">
            <span>Tháng KPI:</span>
            <select
              value={activeMonth}
              onChange={(e) => setSelectedMarketMonth(e.target.value)}
              className="rounded-lg border border-[#D7E1F1] bg-white px-2.5 py-1.5 text-xs font-semibold text-[#1F2A44]"
            >
              {[...marketMonths].reverse().slice(0, 36).map((m) => (
                <option key={m} value={m}>
                  {fmtMonthVi(m)}
                </option>
              ))}
            </select>
          </label>

          <div className="inline-flex rounded-lg border border-[#D7E1F1] bg-[#F5F8FD] p-0.5">
            {DAILY_RANGES.map((r) => (
              <button
                key={r.key}
                type="button"
                onClick={() => setDailyRange(r.key)}
                className={`px-2.5 py-1.5 text-xs font-medium rounded-md transition-colors cursor-pointer ${
                  dailyRange === r.key
                    ? 'bg-[#1488DB] text-white shadow-xs'
                    : 'text-[#273245] hover:bg-white'
                }`}
              >
                {r.label}
              </button>
            ))}
          </div>

          <button
            type="button"
            onClick={() =>
              exportRowsToExcel(
                monthlySummaryTable.map((r) => ({
                  Thang: r.month,
                  Brent_TB_USD: r.brentAvg,
                  So_Ngay_Brent: r.brentCount,
                  USD_VND_TB: r.fxAvg,
                  So_Ngay_FX: r.fxCount,
                  RON95_TB_VND: r.ron95Avg,
                  So_Ngay_RON95: r.ron95Count,
                  E10_TB_VND: r.e10Avg,
                  So_Ngay_E10: r.e10Count,
                })),
                'NowCPI_Market_Monthly_Summary',
                'Market_Summary',
              )
            }
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg border border-[#D7E1F1] bg-white hover:bg-blue-50 text-[#1E5AA8] text-xs font-semibold cursor-pointer"
          >
            <Icon icon="mdi:microsoft-excel" className="w-4 h-4 text-[#16A34A]" />
            Xuất Excel
          </button>
        </div>
      </div>

      {/* Monthly KPI Cards */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
        <KpiCard
          title={`Dầu Brent TB (${fmtMonthVi(activeMonth)})`}
          value={selectedMonthRow?.brentAvg ? `${fmtNum(selectedMonthRow.brentAvg)} USD` : '—'}
          subtitle={`Biên độ: ${fmtNum(selectedMonthRow?.brentMin)} – ${fmtNum(selectedMonthRow?.brentMax)} USD/thùng`}
          badge={`${selectedMonthRow?.brentCount ?? 0} ngày quan sát`}
          badgeTone={(selectedMonthRow?.brentCount ?? 0) > 0 ? 'info' : 'neutral'}
          icon="mdi:oil"
          accentColor="#2C7DA0"
        />
        <KpiCard
          title={`Tỷ giá USD/VND TB (${fmtMonthVi(activeMonth)})`}
          value={selectedMonthRow?.fxAvg ? `${fmtInt(selectedMonthRow.fxAvg)} ₫` : '—'}
          subtitle={`Biên độ: ${fmtInt(selectedMonthRow?.fxMin)} – ${fmtInt(selectedMonthRow?.fxMax)} ₫`}
          badge={`${selectedMonthRow?.fxCount ?? 0} ngày quan sát`}
          badgeTone={(selectedMonthRow?.fxCount ?? 0) > 0 ? 'info' : 'neutral'}
          icon="mdi:currency-usd"
          accentColor="#2563EB"
        />
        <KpiCard
          title={`Xăng RON95 TB (${fmtMonthVi(activeMonth)})`}
          value={selectedMonthRow?.ron95Avg ? `${fmtInt(selectedMonthRow.ron95Avg)} ₫/L` : 'Không có dữ liệu'}
          subtitle="Nguồn: giaxanghomnay API (giữ null khi thiếu)"
          badge={`${selectedMonthRow?.ron95Count ?? 0} ngày quan sát`}
          badgeTone={(selectedMonthRow?.ron95Count ?? 0) > 0 ? 'warning' : 'neutral'}
          icon="mdi:gas-station"
          accentColor="#F97316"
        />
        <KpiCard
          title={`Xăng E10 RON95 TB (${fmtMonthVi(activeMonth)})`}
          value={selectedMonthRow?.e10Avg ? `${fmtInt(selectedMonthRow.e10Avg)} ₫/L` : 'Không có dữ liệu'}
          subtitle="Nguồn: giaxanghomnay API (giữ null khi thiếu)"
          badge={`${selectedMonthRow?.e10Count ?? 0} ngày quan sát`}
          badgeTone={(selectedMonthRow?.e10Count ?? 0) > 0 ? 'success' : 'neutral'}
          icon="mdi:gas-station-outline"
          accentColor="#0D9488"
        />
      </div>

      {/* Daily Charts */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <ChartCard
          title="Diễn biến giá dầu thô Brent theo ngày (USD/thùng)"
          subtitle={`Yahoo Finance (BZ=F) · ${dailySlice.length} ngày hiển thị`}
          icon="mdi:oil"
          note="Chỉ lấy giá đóng cửa phiên giao dịch; ngày nghỉ giữ trống (null), không cộng dồn."
        >
          <EChartBox option={brentOption} height={270} />
        </ChartCard>

        <ChartCard
          title="Diễn biến tỷ giá USD/VND theo ngày (VND/USD)"
          subtitle="Yahoo Finance (VND=X) có cơ chế dự phòng Frankfurter v2"
          icon="mdi:currency-usd"
          note="Phản ánh áp lực lạm phát nhập khẩu thông qua chi phí nguyên vật liệu & hàng tiêu dùng nhập khẩu."
        >
          <EChartBox option={fxOption} height={270} />
        </ChartCard>
      </div>

      <ChartCard
        title="Giá bán lẻ xăng dầu nội địa theo ngày — RON95 & E10 RON95 (VND/lít)"
        subtitle="Biểu đồ bậc thang (step line) phản ánh đúng các kỳ điều hành giá xăng dầu Việt Nam"
        icon="mdi:gas-station"
        note="Tuân thủ quy tắc chất lượng NowCPI: giai đoạn không phát sinh bản ghi sản phẩm được giữ NULL, tuyệt đối không điền 0."
      >
        <EChartBox option={fuelOption} height={280} />
      </ChartCard>

      {/* Monthly Summary Table */}
      <ChartCard
        title="Bảng tổng hợp bình quân tháng và số ngày quan sát (từ T01/2025)"
        subtitle="Giúp kiểm tra đồng thời mức giá bình quân và độ đầy đủ ngày quan sát trong từng tháng"
        icon="mdi:table-eye"
      >
        <div className="overflow-x-auto max-h-80 overflow-y-auto">
          <table className="w-full text-xs text-left border-collapse">
            <thead className="sticky top-0 bg-[#F5F8FD] z-10">
              <tr className="text-[#1F2A44] border-b border-[#D7E1F1]">
                <th className="py-2 px-3 font-semibold">Tháng</th>
                <th className="py-2 px-3 font-semibold text-right">Brent TB ($)</th>
                <th className="py-2 px-3 font-semibold text-right">Ngày Brent</th>
                <th className="py-2 px-3 font-semibold text-right">USD/VND TB</th>
                <th className="py-2 px-3 font-semibold text-right">Ngày FX</th>
                <th className="py-2 px-3 font-semibold text-right">RON95 TB (₫)</th>
                <th className="py-2 px-3 font-semibold text-right">Ngày RON95</th>
                <th className="py-2 px-3 font-semibold text-right">E10 TB (₫)</th>
                <th className="py-2 px-3 font-semibold text-right">Ngày E10</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#EEF2F7]">
              {monthlySummaryTable.map((r) => (
                <tr
                  key={r.month}
                  onClick={() => setSelectedMarketMonth(r.month)}
                  className={`cursor-pointer transition-colors ${
                    r.month === activeMonth ? 'bg-blue-50 font-semibold' : 'hover:bg-gray-50'
                  }`}
                >
                  <td className="py-2 px-3 text-[#1F2A44]">{fmtMonthVi(r.month)}</td>
                  <td className="py-2 px-3 text-right">{fmtNum(r.brentAvg, 2)}</td>
                  <td className="py-2 px-3 text-right text-gray-500">{r.brentCount}</td>
                  <td className="py-2 px-3 text-right">{fmtInt(r.fxAvg)}</td>
                  <td className="py-2 px-3 text-right text-gray-500">{r.fxCount}</td>
                  <td className="py-2 px-3 text-right">{fmtInt(r.ron95Avg)}</td>
                  <td className="py-2 px-3 text-right text-gray-500">{r.ron95Count}</td>
                  <td className="py-2 px-3 text-right">{fmtInt(r.e10Avg)}</td>
                  <td className="py-2 px-3 text-right text-gray-500">{r.e10Count}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </ChartCard>
    </div>
  )
}
