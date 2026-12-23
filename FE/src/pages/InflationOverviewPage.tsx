import { useMemo } from 'react'
import { Link } from 'react-router-dom'
import { Icon } from '@iconify/react'
import type { EChartsOption } from 'echarts'
import { useDataStore } from '../store/useDataStore'
import { useDashboardStore } from '../store/useDashboardStore'
import { KpiCard } from '../components/KpiCard'
import { ChartCard } from '../components/ChartCard'
import { EChartBox } from '../components/EChartBox'
import { GOVERNMENT_STYLE_COOL_PALETTE, THEME_COLORS } from '../constants/colors'
import { fmtInt, fmtMonthVi, fmtNum, fmtPct } from '../utils/format'
import { exportRowsToExcel } from '../utils/exportExcel'

const RANGES: Array<{ key: '12m' | '24m' | '60m' | 'all'; label: string }> = [
  { key: '12m', label: '12 tháng' },
  { key: '24m', label: '24 tháng' },
  { key: '60m', label: '5 năm' },
  { key: 'all', label: 'Toàn bộ (2015–2026)' },
]

export function InflationOverviewPage() {
  const { overviewRange, setOverviewRange } = useDashboardStore()
  const { monthlyOverview, nowcastBundle } = useDataStore()
  const cpiMonths = useMemo(() => monthlyOverview.filter((r) => r.cpiIndex !== null), [monthlyOverview])
  const latestCpiRow = cpiMonths[cpiMonths.length - 1]
  const nc = nowcastBundle.currentNowcast

  const filtered = useMemo(() => {
    if (overviewRange === '12m') return cpiMonths.slice(-12)
    if (overviewRange === '24m') return cpiMonths.slice(-24)
    if (overviewRange === '60m') return cpiMonths.slice(-60)
    return cpiMonths
  }, [cpiMonths, overviewRange])

  const momYoyOption: EChartsOption = useMemo(() => {
    const months = filtered.map((r) => r.month)
    const momData = filtered.map((r) => ({
      value: r.cpiMom,
      itemStyle: {
        color:
          r.cpiMom === null
            ? '#9CA3AF'
            : r.cpiMom >= 0
              ? GOVERNMENT_STYLE_COOL_PALETTE[0]
              : THEME_COLORS.danger,
        borderRadius: r.cpiMom !== null && r.cpiMom >= 0 ? [3, 3, 0, 0] : [0, 0, 3, 3],
      },
    }))
    const yoyData = filtered.map((r) => r.cpiYoy)

    return {
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'cross' },
        valueFormatter: (val) => (val === null || val === undefined ? '—' : `${Number(val).toFixed(2)}%`),
      },
      legend: {
        top: 0,
        left: 'center',
        data: ['CPI MoM (% tháng trước)', 'CPI YoY (% cùng kỳ năm trước)'],
        textStyle: { fontSize: 11 },
      },
      grid: { left: 48, right: 54, top: 46, bottom: 32 },
      xAxis: {
        type: 'category',
        data: months,
        axisLabel: { fontSize: 10, color: '#4B5563' },
        axisLine: { lineStyle: { color: '#D7E1F1' } },
      },
      yAxis: [
        {
          type: 'value',
          name: 'MoM (%)',
          nameTextStyle: { fontSize: 10, color: '#6B7280' },
          axisLabel: { fontSize: 10, formatter: '{value}%' },
          splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
        },
        {
          type: 'value',
          name: 'YoY (%)',
          nameTextStyle: { fontSize: 10, color: '#6B7280' },
          axisLabel: { fontSize: 10, formatter: '{value}%' },
          splitLine: { show: false },
        },
      ],
      series: [
        {
          name: 'CPI MoM (% tháng trước)',
          type: 'bar',
          barMaxWidth: 18,
          data: momData,
        },
        {
          name: 'CPI YoY (% cùng kỳ năm trước)',
          type: 'line',
          yAxisIndex: 1,
          smooth: true,
          symbolSize: 5,
          lineStyle: { width: 2.5, color: THEME_COLORS.warningDeep },
          itemStyle: { color: THEME_COLORS.warningDeep },
          data: yoyData,
          markLine: {
            silent: true,
            symbol: 'none',
            label: { formatter: 'Ngưỡng tham chiếu 4,5%', position: 'insideEndTop', fontSize: 10 },
            lineStyle: { color: THEME_COLORS.danger, type: 'dashed', width: 1.2 },
            data: [{ yAxis: 4.5 }],
          },
        },
      ],
    }
  }, [filtered])

  const indexOption: EChartsOption = useMemo(() => {
    const months = filtered.map((r) => r.month)
    const vals = filtered.map((r) => r.cpiIndex)
    return {
      tooltip: {
        trigger: 'axis',
        valueFormatter: (val) => (val === null || val === undefined ? '—' : Number(val).toFixed(2)),
      },
      grid: { left: 48, right: 20, top: 20, bottom: 32 },
      xAxis: {
        type: 'category',
        data: months,
        axisLabel: { fontSize: 10, color: '#4B5563' },
        axisLine: { lineStyle: { color: '#D7E1F1' } },
      },
      yAxis: {
        type: 'value',
        scale: true,
        axisLabel: { fontSize: 10 },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      series: [
        {
          name: 'Chỉ số CPI Tổng thể',
          type: 'line',
          smooth: true,
          symbol: 'circle',
          symbolSize: 4,
          lineStyle: { width: 2.5, color: GOVERNMENT_STYLE_COOL_PALETTE[0] },
          itemStyle: { color: GOVERNMENT_STYLE_COOL_PALETTE[0] },
          areaStyle: {
            color: {
              type: 'linear',
              x: 0,
              y: 0,
              x2: 0,
              y2: 1,
              colorStops: [
                { offset: 0, color: 'rgba(44, 125, 160, 0.28)' },
                { offset: 1, color: 'rgba(44, 125, 160, 0.02)' },
              ],
            },
          },
          data: vals,
        },
      ],
    }
  }, [filtered])

  const recentTableRows = useMemo(() => [...cpiMonths].slice(-12).reverse(), [cpiMonths])

  return (
    <div className="space-y-4">
      {/* Page Title & Filter Bar */}
      <div className="ktxh-card p-4 flex flex-col md:flex-row md:items-center justify-between gap-3">
        <div>
          <h2 className="text-lg font-bold text-[#1F2A44]">
            Tổng quan Lạm phát Việt Nam (Headline CPI)
          </h2>
          <p className="text-xs text-gray-500 mt-0.5">
            Nguồn: <code className="text-[#1E5AA8]">gold_powerbi_monthly_overview</code> (IMF SDMX) ·
            Các thẻ KPI bên dưới cố định theo kỳ thực tế mới nhất ({fmtMonthVi(latestCpiRow?.month)}),
            bộ lọc chỉ tác động lên biểu đồ lịch sử.
          </p>
        </div>

        <div className="flex items-center gap-2 flex-wrap">
          <div className="inline-flex rounded-lg border border-[#D7E1F1] bg-[#F5F8FD] p-0.5">
            {RANGES.map((r) => (
              <button
                key={r.key}
                type="button"
                onClick={() => setOverviewRange(r.key)}
                className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors cursor-pointer ${
                  overviewRange === r.key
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
                filtered.map((r) => ({
                  Thang: r.month,
                  CPI_Index: r.cpiIndex,
                  CPI_MoM_Pct: r.cpiMom,
                  CPI_YoY_Pct: r.cpiYoy,
                  Brent_Avg_USD: r.brentAvg,
                  USD_VND_Avg: r.fxAvg,
                })),
                `NowCPI_Inflation_Overview_${overviewRange}`,
                'Inflation_Overview',
              )
            }
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg border border-[#D7E1F1] bg-white hover:bg-blue-50 text-[#1E5AA8] text-xs font-semibold transition-colors cursor-pointer"
          >
            <Icon icon="mdi:microsoft-excel" className="w-4 h-4 text-[#16A34A]" />
            Xuất Excel
          </button>
        </div>
      </div>

      {/* Fixed Latest KPI Row */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
        <KpiCard
          title="CPI MoM Kỳ mới nhất"
          value={fmtPct(latestCpiRow?.cpiMom)}
          subtitle={`Kỳ quan sát: ${fmtMonthVi(latestCpiRow?.month)}`}
          badge={(latestCpiRow?.cpiMom ?? 0) >= 0 ? 'Tăng so với tháng trước' : 'Giảm so với tháng trước'}
          badgeTone={(latestCpiRow?.cpiMom ?? 0) >= 0 ? 'warning' : 'success'}
          icon="mdi:chart-bar"
          accentColor="#2C7DA0"
        />

        <KpiCard
          title="CPI YoY Cùng kỳ năm trước"
          value={fmtPct(latestCpiRow?.cpiYoy)}
          subtitle={`So với ${fmtMonthVi(latestCpiRow?.month ? `${Number(latestCpiRow.month.slice(0, 4)) - 1}-${latestCpiRow.month.slice(5, 7)}` : '')}`}
          badge={(latestCpiRow?.cpiYoy ?? 0) <= 4.5 ? 'Trong ngưỡng kiểm soát ≤4,5%' : 'Vượt ngưỡng 4,5%'}
          badgeTone={(latestCpiRow?.cpiYoy ?? 0) <= 4.5 ? 'success' : 'danger'}
          icon="mdi:trending-up"
          accentColor="#F97316"
        />

        <KpiCard
          title="Chỉ số CPI Tổng thể (Index)"
          value={fmtNum(latestCpiRow?.cpiIndex, 2)}
          subtitle={`Chuỗi IMF SDMX · ${cpiMonths.length} tháng dữ liệu`}
          badge="Phi cộng tính (Index)"
          badgeTone="neutral"
          icon="mdi:counter"
          accentColor="#1E5AA8"
        />

        <KpiCard
          title={`Nowcast CPI MoM (${fmtMonthVi(nc.target_month)})`}
          value={fmtPct(nc.nowcast_mom_percent)}
          subtitle={`KTC 90%: ${fmtPct(nc.prediction_interval_lower_mom_percent)} → ${fmtPct(nc.prediction_interval_upper_mom_percent)}`}
          badge="Full Multi-source Ridge"
          badgeTone="info"
          icon="mdi:radar"
          accentColor="#2563EB"
          footer={
            <Link
              to="/nowcast"
              className="text-[#1488DB] hover:text-[#1E3A8A] font-semibold inline-flex items-center gap-1"
            >
              Xem chi tiết bối cảnh Cutoff & KTC 90%
              <Icon icon="mdi:arrow-right" className="w-3.5 h-3.5" />
            </Link>
          }
        />
      </div>

      {/* Charts Grid */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
        <ChartCard
          title="Diễn biến tốc độ tăng CPI theo tháng (MoM %) và cùng kỳ năm trước (YoY %)"
          subtitle={`Hiển thị ${filtered.length} tháng quan sát (${filtered[0]?.month} → ${filtered[filtered.length - 1]?.month})`}
          icon="mdi:chart-timeline-variant"
          className="lg:col-span-7"
          note="Cột xanh/đỏ biểu diễn CPI MoM % (trục trái); đường cam biểu diễn CPI YoY % (trục phải) kèm mốc tham chiếu 4,5%."
        >
          <EChartBox option={momYoyOption} height={320} />
        </ChartCard>

        <ChartCard
          title="Xu hướng Chỉ số giá tiêu dùng tổng thể (Headline CPI Index)"
          subtitle="Mức chỉ số gốc theo tháng — không cộng dồn theo năm"
          icon="mdi:chart-areaspline"
          className="lg:col-span-5"
          note="Chỉ số phản ánh mặt bằng giá tích lũy của Việt Nam theo chuỗi chuẩn hóa từ IMF SDMX."
        >
          <EChartBox option={indexOption} height={320} />
        </ChartCard>
      </div>

      {/* Recent 12 Months Detail Table */}
      <ChartCard
        title="Bảng tổng hợp 12 kỳ CPI gần nhất và tín hiệu thị trường đi kèm"
        subtitle="Đối chiếu nhanh CPI với mặt bằng giá dầu Brent và tỷ giá USD/VND bình quân tháng"
        icon="mdi:table"
      >
        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left border-collapse">
            <thead>
              <tr className="bg-[#F5F8FD] text-[#1F2A44] border-b border-[#D7E1F1]">
                <th className="py-2.5 px-3 font-semibold">Kỳ quan sát</th>
                <th className="py-2.5 px-3 font-semibold text-right">CPI Index</th>
                <th className="py-2.5 px-3 font-semibold text-right">CPI MoM (%)</th>
                <th className="py-2.5 px-3 font-semibold text-right">CPI YoY (%)</th>
                <th className="py-2.5 px-3 font-semibold text-right">Brent TB (USD/bbl)</th>
                <th className="py-2.5 px-3 font-semibold text-right">USD/VND TB</th>
                <th className="py-2.5 px-3 font-semibold text-right">IIP YoY (%)</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#EEF2F7]">
              {recentTableRows.map((row) => (
                <tr key={row.month} className="hover:bg-blue-50/40 transition-colors">
                  <td className="py-2 px-3 font-semibold text-[#1F2A44]">{fmtMonthVi(row.month)}</td>
                  <td className="py-2 px-3 text-right font-medium">{fmtNum(row.cpiIndex, 2)}</td>
                  <td
                    className={`py-2 px-3 text-right font-semibold ${
                      (row.cpiMom ?? 0) > 0
                        ? 'text-[#DC2626]'
                        : (row.cpiMom ?? 0) < 0
                          ? 'text-[#16A34A]'
                          : 'text-gray-600'
                    }`}
                  >
                    {fmtPct(row.cpiMom)}
                  </td>
                  <td className="py-2 px-3 text-right font-semibold text-[#1E5AA8]">
                    {fmtPct(row.cpiYoy)}
                  </td>
                  <td className="py-2 px-3 text-right">{fmtNum(row.brentAvg, 2)}</td>
                  <td className="py-2 px-3 text-right">{fmtInt(row.fxAvg)}</td>
                  <td className="py-2 px-3 text-right">{fmtPct(row.iipYoy)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </ChartCard>
    </div>
  )
}
