import { useMemo } from 'react'
import { Icon } from '@iconify/react'
import type { EChartsOption } from 'echarts'
import { useDataStore } from '../store/useDataStore'
import { useDashboardStore } from '../store/useDashboardStore'
import { KpiCard } from '../components/KpiCard'
import { ChartCard } from '../components/ChartCard'
import { EChartBox } from '../components/EChartBox'
import { GOVERNMENT_STYLE_COOL_PALETTE, THEME_COLORS } from '../constants/colors'
import { fmtMonthVi, fmtNum, fmtPct } from '../utils/format'
import { exportRowsToExcel } from '../utils/exportExcel'

const IIP_RANGES: Array<{ key: '24m' | '60m' | 'all'; label: string }> = [
  { key: '24m', label: '24 tháng' },
  { key: '60m', label: '5 năm' },
  { key: 'all', label: 'Toàn bộ (2017–2026)' },
]

export function IndustrialProductionPage() {
  const { iipRange, setIipRange } = useDashboardStore()
  const { iipMonthly } = useDataStore()
  const latestIipRow = iipMonthly[iipMonthly.length - 1]

  const filtered = useMemo(() => {
    if (iipRange === '24m') return iipMonthly.slice(-24)
    if (iipRange === '60m') return iipMonthly.slice(-60)
    return iipMonthly
  }, [iipMonthly, iipRange])

  const preRebaseLatest = useMemo(
    () => iipMonthly.find((r) => r.month === '2026-09') ?? iipMonthly[iipMonthly.length - 3],
    [iipMonthly],
  )

  const indexOption: EChartsOption = useMemo(
    () => ({
      tooltip: {
        trigger: 'axis',
        valueFormatter: (v) => (v === null || v === undefined ? '—' : fmtNum(Number(v), 2)),
      },
      grid: { left: 48, right: 20, top: 20, bottom: 32 },
      xAxis: {
        type: 'category',
        data: filtered.map((r) => r.month),
        axisLabel: { fontSize: 10 },
      },
      yAxis: {
        type: 'value',
        scale: true,
        axisLabel: { fontSize: 10 },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      series: [
        {
          name: 'IIP Total Index',
          type: 'line',
          smooth: true,
          symbolSize: 5,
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
                { offset: 0, color: 'rgba(44, 125, 160, 0.22)' },
                { offset: 1, color: 'rgba(44, 125, 160, 0.02)' },
              ],
            },
          },
          data: filtered.map((r) => r.index),
        },
      ],
    }),
    [filtered],
  )

  const yoyOption: EChartsOption = useMemo(
    () => ({
      tooltip: {
        trigger: 'axis',
        valueFormatter: (v) => (v === null || v === undefined ? '—' : fmtPct(Number(v), 2)),
      },
      grid: { left: 48, right: 20, top: 20, bottom: 32 },
      xAxis: {
        type: 'category',
        data: filtered.map((r) => r.month),
        axisLabel: { fontSize: 10 },
      },
      yAxis: {
        type: 'value',
        axisLabel: { fontSize: 10, formatter: '{value}%' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      series: [
        {
          name: 'Tăng trưởng IIP YoY (%)',
          type: 'bar',
          barMaxWidth: 18,
          data: filtered.map((r) => ({
            value: r.yoy,
            itemStyle: {
              color:
                r.yoy === null
                  ? '#9CA3AF'
                  : r.yoy >= 0
                    ? THEME_COLORS.success
                    : THEME_COLORS.danger,
              borderRadius: r.yoy !== null && r.yoy >= 0 ? [3, 3, 0, 0] : [0, 0, 3, 3],
            },
          })),
          markLine: {
            silent: true,
            symbol: 'none',
            lineStyle: { color: '#64748B', width: 1.2 },
            data: [{ yAxis: 0 }],
          },
        },
      ],
    }),
    [filtered],
  )

  const detailRows = useMemo(() => [...filtered].reverse(), [filtered])

  return (
    <div className="space-y-4">
      <div className="ktxh-card p-4 flex flex-col md:flex-row md:items-center justify-between gap-3">
        <div>
          <h2 className="text-lg font-bold text-[#1F2A44]">
            Chỉ số Sản xuất Công nghiệp Việt Nam (IIP — NSO SDMX)
          </h2>
          <p className="text-xs text-gray-500 mt-0.5">
            Nguồn: <code className="text-[#1E5AA8]">gold_iip_monthly</code> (NSO Việt Nam{' '}
            <code>IIPVNM.xml</code>) · Tầng Gold tự động tính tốc độ tăng cùng kỳ (YoY %) bằng phép so
            sánh cùng tháng năm trước.
          </p>
        </div>

        <div className="flex items-center gap-2 flex-wrap">
          <div className="inline-flex rounded-lg border border-[#D7E1F1] bg-[#F5F8FD] p-0.5">
            {IIP_RANGES.map((r) => (
              <button
                key={r.key}
                type="button"
                onClick={() => setIipRange(r.key)}
                className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors cursor-pointer ${
                  iipRange === r.key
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
                detailRows.map((r) => ({
                  Thang: r.month,
                  IIP_Index: r.index,
                  IIP_YoY_Pct: r.yoy,
                  Available_At: r.availableAt,
                })),
                `NowCPI_IIP_${iipRange}`,
                'IIP_Monthly',
              )
            }
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg border border-[#D7E1F1] bg-white hover:bg-blue-50 text-[#1E5AA8] text-xs font-semibold cursor-pointer"
          >
            <Icon icon="mdi:microsoft-excel" className="w-4 h-4 text-[#16A34A]" />
            Xuất Excel
          </button>
        </div>
      </div>

      {/* Analytical callout on NSO base-year rebasing */}
      <div className="rounded-xl border border-amber-300 bg-amber-50 px-4 py-3 flex items-start gap-2.5 text-xs text-amber-900">
        <Icon icon="mdi:alert-circle-outline" className="w-4 h-4 text-amber-600 mt-0.5 shrink-0" />
        <div>
          <span className="font-bold">Lưu ý phân tích dữ liệu NSO IIP (đổi kỳ gốc chỉ số): </span>
          Từ kỳ <strong>T10/2026</strong>, chỉ số gốc trong nguồn NSO SDMX chuyển đổi mặt bằng từ ~219,29
          (T09/2026) xuống ~103,56 (T10/2026) và 118,55 (T11/2026). Do công thức{' '}
          <code>gold_iip_monthly</code> so sánh trực tiếp cùng tháng năm trước chưa chuẩn hóa nối gốc
          (base rebasing), YoY hai tháng cuối xuất hiện mức âm sâu ({fmtPct(latestIipRow?.yoy)}). Trước kỳ đổi
          gốc (T09/2026), tăng trưởng IIP YoY duy trì tích cực ở mức{' '}
          <strong>{fmtPct(preRebaseLatest?.yoy)}</strong>.
        </div>
      </div>

      {/* Fixed KPI Cards */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
        <KpiCard
          title="Chỉ số IIP Kỳ mới nhất"
          value={fmtNum(latestIipRow?.index, 2)}
          subtitle={`Kỳ quan sát: ${fmtMonthVi(latestIipRow?.month)}`}
          badge="NSO Total Index"
          badgeTone="info"
          icon="mdi:factory"
          accentColor="#2C7DA0"
        />
        <KpiCard
          title="IIP YoY (Công thức Gold trực tiếp)"
          value={fmtPct(latestIipRow?.yoy)}
          subtitle={`Kỳ ${fmtMonthVi(latestIipRow?.month)} (ảnh hưởng đổi kỳ gốc)`}
          badge="Cần lưu ý kỳ gốc"
          badgeTone="warning"
          icon="mdi:chart-line-variant"
          accentColor="#F59E0B"
        />
        <KpiCard
          title={`IIP YoY trước đổi gốc (${fmtMonthVi(preRebaseLatest?.month)})`}
          value={fmtPct(preRebaseLatest?.yoy)}
          subtitle={`Chỉ số gốc: ${fmtNum(preRebaseLatest?.index, 2)}`}
          badge="Xu hướng mở rộng"
          badgeTone="success"
          icon="mdi:trending-up"
          accentColor="#16A34A"
        />
        <KpiCard
          title="Độ dài chuỗi lịch sử IIP"
          value={`${iipMonthly.length} tháng`}
          subtitle={`Từ ${fmtMonthVi(iipMonthly[0]?.month)} đến ${fmtMonthVi(latestIipRow?.month)}`}
          badge="100% hợp lệ Silver QC"
          badgeTone="neutral"
          icon="mdi:database-outline"
          accentColor="#1E5AA8"
        />
      </div>

      {/* Charts */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <ChartCard
          title="Diễn biến Chỉ số Sản xuất Công nghiệp (IIP Index)"
          subtitle="Mức chỉ số gốc theo tháng (không cộng dồn)"
          icon="mdi:chart-line"
        >
          <EChartBox option={indexOption} height={310} />
        </ChartCard>

        <ChartCard
          title="Tăng trưởng IIP cùng kỳ năm trước (YoY %)"
          subtitle="Màu phân kỳ quanh mốc 0%: xanh lá (mở rộng), đỏ (thu hẹp / đổi kỳ gốc)"
          icon="mdi:chart-bar"
        >
          <EChartBox option={yoyOption} height={310} />
        </ChartCard>
      </div>

      {/* Detail Table */}
      <ChartCard
        title="Bảng chi tiết Chỉ số Sản xuất Công nghiệp theo tháng"
        subtitle="Hiển thị đầy đủ kỳ quan sát, chỉ số gốc và tốc độ tăng YoY %"
        icon="mdi:table"
      >
        <div className="overflow-x-auto max-h-80 overflow-y-auto">
          <table className="w-full text-xs text-left border-collapse">
            <thead className="sticky top-0 bg-[#F5F8FD] z-10">
              <tr className="text-[#1F2A44] border-b border-[#D7E1F1]">
                <th className="py-2 px-3 font-semibold">Tháng</th>
                <th className="py-2 px-3 font-semibold text-right">IIP Index</th>
                <th className="py-2 px-3 font-semibold text-right">Tăng trưởng YoY (%)</th>
                <th className="py-2 px-3 font-semibold">Trạng thái</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#EEF2F7]">
              {detailRows.map((r) => (
                <tr key={r.month} className="hover:bg-blue-50/40">
                  <td className="py-2 px-3 font-semibold text-[#1F2A44]">{fmtMonthVi(r.month)}</td>
                  <td className="py-2 px-3 text-right font-medium">{fmtNum(r.index, 2)}</td>
                  <td
                    className={`py-2 px-3 text-right font-semibold ${
                      r.yoy === null
                        ? 'text-gray-400'
                        : r.yoy >= 0
                          ? 'text-[#16A34A]'
                          : 'text-[#DC2626]'
                    }`}
                  >
                    {fmtPct(r.yoy)}
                  </td>
                  <td className="py-2 px-3">
                    {r.month >= '2026-10' ? (
                      <span className="px-2 py-0.5 rounded-full bg-amber-50 text-amber-700 border border-amber-200 text-[11px]">
                        Đổi kỳ gốc NSO
                      </span>
                    ) : r.yoy === null ? (
                      <span className="text-gray-400">Chưa đủ 12 tháng</span>
                    ) : r.yoy >= 0 ? (
                      <span className="px-2 py-0.5 rounded-full bg-green-50 text-green-700 border border-green-200 text-[11px]">
                        Tăng trưởng dương
                      </span>
                    ) : (
                      <span className="px-2 py-0.5 rounded-full bg-red-50 text-red-700 border border-red-200 text-[11px]">
                        Suy giảm YoY
                      </span>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </ChartCard>
    </div>
  )
}
