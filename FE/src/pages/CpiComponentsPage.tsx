import { useMemo } from 'react'
import { Icon } from '@iconify/react'
import type { EChartsOption } from 'echarts'
import { useDataStore } from '../store/useDataStore'
import { useDashboardStore } from '../store/useDashboardStore'
import { KpiCard } from '../components/KpiCard'
import { ChartCard } from '../components/ChartCard'
import { EChartBox } from '../components/EChartBox'
import { GOVERNMENT_STYLE_COOL_PALETTE, QUALITATIVE_PALETTE, THEME_COLORS } from '../constants/colors'
import { fmtMonthVi, fmtNum, fmtPct } from '../utils/format'
import { exportRowsToExcel } from '../utils/exportExcel'

export function CpiComponentsPage() {
  const { selectedComponentMonth, setSelectedComponentMonth } = useDashboardStore()
  const { cpiComponents } = useDataStore()
  const componentMonths = useMemo(
    () => Array.from(new Set(cpiComponents.map((r) => r.month))).sort(),
    [cpiComponents],
  )

  const activeMonth = componentMonths.includes(selectedComponentMonth)
    ? selectedComponentMonth
    : componentMonths[componentMonths.length - 1]

  const monthRows = useMemo(
    () => cpiComponents.filter((r) => r.month === activeMonth),
    [cpiComponents, activeMonth],
  )

  const highestMom = useMemo(() => {
    const valid = monthRows.filter((r) => r.mom !== null)
    return valid.sort((a, b) => (b.mom ?? -999) - (a.mom ?? -999))[0]
  }, [monthRows])

  const lowestMom = useMemo(() => {
    const valid = monthRows.filter((r) => r.mom !== null)
    return valid.sort((a, b) => (a.mom ?? 999) - (b.mom ?? 999))[0]
  }, [monthRows])

  const highestYoy = useMemo(() => {
    const valid = monthRows.filter((r) => r.yoy !== null)
    return valid.sort((a, b) => (b.yoy ?? -999) - (a.yoy ?? -999))[0]
  }, [monthRows])

  const momBarOption: EChartsOption = useMemo(() => {
    const sorted = [...monthRows]
      .filter((r) => r.mom !== null)
      .sort((a, b) => (a.mom ?? 0) - (b.mom ?? 0))
    return {
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'shadow' },
        formatter: (params: unknown) => {
          const item = Array.isArray(params) ? params[0] : params
          const p = item as { dataIndex: number }
          const row = sorted[p.dataIndex]
          return `<b>${row.code} — ${row.nameVi}</b><br/>MoM: <b>${fmtPct(row.mom)}</b><br/>YoY: ${fmtPct(row.yoy)}<br/>Chỉ số gốc: ${fmtNum(row.index, 2)}`
        },
      },
      grid: { left: 165, right: 32, top: 12, bottom: 26 },
      xAxis: {
        type: 'value',
        axisLabel: { fontSize: 10, formatter: '{value}%' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      yAxis: {
        type: 'category',
        data: sorted.map((r) => `${r.code} ${r.nameVi}`),
        axisLabel: { fontSize: 10, width: 155, overflow: 'truncate' },
      },
      series: [
        {
          type: 'bar',
          barMaxWidth: 16,
          data: sorted.map((r) => ({
            value: r.mom,
            itemStyle: {
              color: (r.mom ?? 0) >= 0 ? THEME_COLORS.danger : THEME_COLORS.success,
              borderRadius: (r.mom ?? 0) >= 0 ? [0, 3, 3, 0] : [3, 0, 0, 3],
            },
          })),
          label: {
            show: true,
            position: 'right',
            fontSize: 10,
            formatter: (p) => fmtPct(Number(p.value), 2),
          },
        },
      ],
    }
  }, [monthRows])

  const yoyBarOption: EChartsOption = useMemo(() => {
    const sorted = [...monthRows]
      .filter((r) => r.yoy !== null)
      .sort((a, b) => (a.yoy ?? 0) - (b.yoy ?? 0))
    return {
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'shadow' },
        formatter: (params: unknown) => {
          const item = Array.isArray(params) ? params[0] : params
          const p = item as { dataIndex: number }
          const row = sorted[p.dataIndex]
          return `<b>${row.code} — ${row.nameVi}</b><br/>YoY: <b>${fmtPct(row.yoy)}</b><br/>MoM: ${fmtPct(row.mom)}<br/>Chỉ số gốc: ${fmtNum(row.index, 2)}`
        },
      },
      grid: { left: 165, right: 36, top: 12, bottom: 26 },
      xAxis: {
        type: 'value',
        axisLabel: { fontSize: 10, formatter: '{value}%' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      yAxis: {
        type: 'category',
        data: sorted.map((r) => `${r.code} ${r.nameVi}`),
        axisLabel: { fontSize: 10, width: 155, overflow: 'truncate' },
      },
      series: [
        {
          type: 'bar',
          barMaxWidth: 16,
          data: sorted.map((r) => ({
            value: r.yoy,
            itemStyle: {
              color: (r.yoy ?? 0) >= 0 ? GOVERNMENT_STYLE_COOL_PALETTE[0] : '#52B788',
              borderRadius: (r.yoy ?? 0) >= 0 ? [0, 3, 3, 0] : [3, 0, 0, 3],
            },
          })),
          label: {
            show: true,
            position: 'right',
            fontSize: 10,
            formatter: (p) => fmtPct(Number(p.value), 2),
          },
        },
      ],
    }
  }, [monthRows])

  // Independent 18-month historical heatmap (does not collapse to 1 month when user changes month slicer)
  const heatmapOption: EChartsOption = useMemo(() => {
    const recent18 = componentMonths.slice(-18)
    const groups = Array.from(
      new Map(cpiComponents.map((r) => [r.code, `${r.code} ${r.nameVi}`])).entries(),
    ).sort((a, b) => a[0].localeCompare(b[0]))

    const lookup = new Map(cpiComponents.map((r) => [`${r.code}|${r.month}`, r.mom]))
    const data: Array<[number, number, number | string]> = []
    groups.forEach(([code], yi) => {
      recent18.forEach((m, xi) => {
        const val = lookup.get(`${code}|${m}`)
        data.push([xi, yi, val !== undefined && val !== null ? Number(val.toFixed(2)) : '-'])
      })
    })

    return {
      tooltip: {
        position: 'top',
        formatter: (params: unknown) => {
          const p = params as { value: [number, number, number | string] }
          const [xi, yi, val] = p.value
          return `<b>${groups[yi][1]}</b><br/>Kỳ: ${fmtMonthVi(recent18[xi])}<br/>MoM: <b>${val === '-' ? '—' : `${val}%`}</b>`
        },
      },
      grid: { left: 165, right: 20, top: 14, bottom: 54 },
      xAxis: {
        type: 'category',
        data: recent18.map((m) => m.slice(2)),
        axisLabel: { fontSize: 10 },
        splitArea: { show: true },
      },
      yAxis: {
        type: 'category',
        data: groups.map((g) => g[1]),
        axisLabel: { fontSize: 10, width: 155, overflow: 'truncate' },
        splitArea: { show: true },
      },
      visualMap: {
        min: -2.5,
        max: 2.5,
        calculable: true,
        orient: 'horizontal',
        left: 'center',
        bottom: 0,
        itemHeight: 140,
        itemWidth: 12,
        text: ['Tăng mạnh (%)', 'Giảm mạnh (%)'],
        textStyle: { fontSize: 10 },
        inRange: {
          color: ['#16A34A', '#86EFAC', '#F8FAFC', '#FDE68A', '#F97316', '#DC2626'],
        },
      },
      series: [
        {
          name: 'CPI Component MoM %',
          type: 'heatmap',
          data,
          label: {
            show: true,
            fontSize: 9,
            formatter: (p) => {
              const v = (p.value as [number, number, number | string])[2]
              return v === '-' ? '' : `${Number(v).toFixed(1)}`
            },
          },
          emphasis: {
            itemStyle: { shadowBlur: 6, shadowColor: 'rgba(0,0,0,0.25)' },
          },
        },
      ],
    }
  }, [componentMonths, cpiComponents])

  const scatterOption: EChartsOption = useMemo(() => {
    const pts = monthRows.filter((r) => r.mom !== null && r.yoy !== null)
    return {
      tooltip: {
        formatter: (params: unknown) => {
          const p = params as { dataIndex: number }
          const r = pts[p.dataIndex]
          return `<b>${r.code} — ${r.nameVi}</b><br/>MoM: <b>${fmtPct(r.mom)}</b><br/>YoY: <b>${fmtPct(r.yoy)}</b><br/>Chỉ số gốc: ${fmtNum(r.index, 2)}`
        },
      },
      grid: { left: 48, right: 24, top: 24, bottom: 42 },
      xAxis: {
        name: 'MoM (%)',
        nameLocation: 'middle',
        nameGap: 24,
        axisLabel: { fontSize: 10, formatter: '{value}%' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      yAxis: {
        name: 'YoY (%)',
        axisLabel: { fontSize: 10, formatter: '{value}%' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      series: [
        {
          type: 'scatter',
          symbolSize: 15,
          data: pts.map((r, i) => ({
            value: [r.mom, r.yoy],
            name: r.code,
            itemStyle: { color: QUALITATIVE_PALETTE[i % QUALITATIVE_PALETTE.length] },
          })),
          label: {
            show: true,
            position: 'top',
            fontSize: 10,
            fontWeight: 600,
            formatter: (p) => (p.data as { name: string }).name,
          },
          markLine: {
            silent: true,
            symbol: 'none',
            lineStyle: { color: '#94A3B8', type: 'dashed' },
            data: [{ xAxis: 0 }, { yAxis: 0 }],
          },
        },
      ],
    }
  }, [monthRows])

  return (
    <div className="space-y-4">
      {/* Header & Single-Month Slicer */}
      <div className="ktxh-card p-4 flex flex-col md:flex-row md:items-center justify-between gap-3">
        <div>
          <h2 className="text-lg font-bold text-[#1F2A44]">
            Phân rã 12 Nhóm hàng Thành phần CPI (Chuẩn COICOP)
          </h2>
          <p className="text-xs text-gray-500 mt-0.5">
            Nguồn: <code className="text-[#1E5AA8]">gold_powerbi_cpi_components</code> · Chọn 1 tháng
            đối chiếu cho các biểu đồ xếp hạng và phân tán; bản đồ nhiệt giữ cố định 18 tháng gần nhất để
            quan sát tính mùa vụ.
          </p>
        </div>

        <div className="flex items-center gap-2 flex-wrap">
          <label className="text-xs font-semibold text-[#273245] flex items-center gap-2">
            <span>Tháng đối chiếu:</span>
            <select
              value={activeMonth}
              onChange={(e) => setSelectedComponentMonth(e.target.value)}
              className="rounded-lg border border-[#D7E1F1] bg-white px-3 py-1.5 text-xs font-semibold text-[#1F2A44] focus:outline-none focus:ring-2 focus:ring-blue-500"
            >
              {[...componentMonths].reverse().map((m) => (
                <option key={m} value={m}>
                  {fmtMonthVi(m)} ({m})
                </option>
              ))}
            </select>
          </label>

          <button
            type="button"
            onClick={() =>
              exportRowsToExcel(
                monthRows.map((r) => ({
                  Ma_COICOP: r.code,
                  Nhom_Hang: r.nameVi,
                  Thang: r.month,
                  Chi_So_Goc: r.index,
                  MoM_Pct: r.mom,
                  YoY_Pct: r.yoy,
                })),
                `NowCPI_Components_${activeMonth}`,
                'CPI_Components',
              )
            }
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg border border-[#D7E1F1] bg-white hover:bg-blue-50 text-[#1E5AA8] text-xs font-semibold transition-colors cursor-pointer"
          >
            <Icon icon="mdi:microsoft-excel" className="w-4 h-4 text-[#16A34A]" />
            Xuất Excel
          </button>
        </div>
      </div>

      {/* KPI Row */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
        <KpiCard
          title="Nhóm tăng MoM mạnh nhất"
          value={fmtPct(highestMom?.mom)}
          subtitle={highestMom ? `${highestMom.code} · ${highestMom.nameVi}` : '—'}
          badge={fmtMonthVi(activeMonth)}
          badgeTone="danger"
          icon="mdi:arrow-up-bold-circle-outline"
          accentColor="#DC2626"
        />
        <KpiCard
          title="Nhóm giảm / thấp nhất (MoM)"
          value={fmtPct(lowestMom?.mom)}
          subtitle={lowestMom ? `${lowestMom.code} · ${lowestMom.nameVi}` : '—'}
          badge={fmtMonthVi(activeMonth)}
          badgeTone="success"
          icon="mdi:arrow-down-bold-circle-outline"
          accentColor="#16A34A"
        />
        <KpiCard
          title="Nhóm tăng YoY cao nhất"
          value={fmtPct(highestYoy?.yoy)}
          subtitle={highestYoy ? `${highestYoy.code} · ${highestYoy.nameVi}` : '—'}
          badge="So với cùng kỳ năm trước"
          badgeTone="warning"
          icon="mdi:fire"
          accentColor="#F59E0B"
        />
        <KpiCard
          title="Độ phủ nhóm hàng COICOP"
          value={`${monthRows.length} / 12 nhóm`}
          subtitle="Chuẩn phân loại COICOP (IMF SDMX)"
          badge={monthRows.length === 12 ? 'Đầy đủ 100%' : 'Thiếu nhóm hàng'}
          badgeTone={monthRows.length === 12 ? 'info' : 'warning'}
          icon="mdi:check-all"
          accentColor="#1E5AA8"
        />
      </div>

      {/* Ranking Bars */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <ChartCard
          title={`Biến động theo tháng (MoM %) — ${fmtMonthVi(activeMonth)}`}
          subtitle="Đỏ: nhóm tăng giá so với tháng trước · Xanh lá: nhóm giảm giá"
          icon="mdi:sort-descending"
        >
          <EChartBox option={momBarOption} height={340} />
        </ChartCard>

        <ChartCard
          title={`Tăng trưởng cùng kỳ năm trước (YoY %) — ${fmtMonthVi(activeMonth)}`}
          subtitle="Phản ánh áp lực lạm phát tích lũy trong 12 tháng của từng nhóm"
          icon="mdi:chart-bar-stacked"
        >
          <EChartBox option={yoyBarOption} height={340} />
        </ChartCard>
      </div>

      {/* Heatmap & Scatter */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
        <ChartCard
          title="Bản đồ nhiệt MoM % theo 12 nhóm hàng (18 tháng gần nhất)"
          subtitle="Độc lập với bộ lọc tháng đối chiếu — hỗ trợ phát hiện quy luật mùa vụ (Tết, năm học mới, điều chỉnh giá xăng/điện)"
          icon="mdi:grid"
          className="lg:col-span-7"
          note="Chỉ số thành phần là tốc độ tăng riêng lẻ từng nhóm, không đại diện cho mức đóng góp vào CPI tổng thể khi chưa nhân quyền số."
        >
          <EChartBox option={heatmapOption} height={380} />
        </ChartCard>

        <ChartCard
          title={`Phân tán MoM % vs YoY % (${fmtMonthVi(activeMonth)})`}
          subtitle="Góc phần tư trên-phải: nhóm vừa tăng nóng ngắn hạn vừa duy trì mặt bằng YoY cao"
          icon="mdi:chart-scatter-plot"
          className="lg:col-span-5"
          note="Di chuột vào từng điểm để xem chính xác chỉ số gốc (Index) không cộng dồn."
        >
          <EChartBox option={scatterOption} height={380} />
        </ChartCard>
      </div>
    </div>
  )
}
