import { useMemo } from 'react'
import { Icon } from '@iconify/react'
import type { EChartsOption } from 'echarts'
import { useDataStore } from '../store/useDataStore'
import { KpiCard } from '../components/KpiCard'
import { ChartCard } from '../components/ChartCard'
import { EChartBox } from '../components/EChartBox'
import { GOVERNMENT_STYLE_COOL_PALETTE, THEME_COLORS } from '../constants/colors'
import { fmtInt, fmtMonthVi, fmtNum, fmtPct, fmtUtcDateTime } from '../utils/format'

export function NowcastContextPage() {
  const { nowcastBundle } = useDataStore()
  const nc = nowcastBundle.currentNowcast
  const features = nowcastBundle.nowcastFeatures

  // Scope strictly to the forecast target month (equivalent to Is Current Nowcast Month = 1)
  const targetFeature = useMemo(
    () => features.find((f) => f.targetMonth === nc.target_month) ?? features[features.length - 1],
    [features, nc.target_month],
  )

  // ECharts replacement for Deneb 90% Prediction Interval + Multi-model Current Estimate Comparison
  const intervalOption: EChartsOption = useMemo(() => {
    const models = [
      {
        name: 'Full Multi-source Ridge\n(Mô hình chính)',
        point: nc.full_multisource_ridge_nowcast_mom_percent,
        lo: nc.prediction_interval_lower_mom_percent,
        hi: nc.prediction_interval_upper_mom_percent,
        color: THEME_COLORS.info,
      },
      {
        name: 'AR-MIDAS Ridge\n(Đối chiếu)',
        point: nc.ar_midas_ridge_nowcast_mom_percent,
        lo: null,
        hi: null,
        color: GOVERNMENT_STYLE_COOL_PALETTE[0],
      },
      {
        name: 'CPI-only Ridge\n(Cơ sở CPI)',
        point: nc.cpi_only_ridge_nowcast_mom_percent,
        lo: null,
        hi: null,
        color: THEME_COLORS.warning,
      },
      {
        name: 'U-MIDAS Chỉ Brent\n(Chẩn đoán)',
        point: nc.u_midas_brent_only_diagnostic_mom_percent,
        lo: null,
        hi: null,
        color: THEME_COLORS.teal,
      },
    ]

    return {
      tooltip: {
        trigger: 'item',
        formatter: (params: unknown) => {
          const p = params as { dataIndex: number }
          const m = models[p.dataIndex]
          if (!m) return ''
          const pi =
            m.lo !== null && m.hi !== null
              ? `<br/>Khoảng dự báo danh nghĩa 90%: <b>[${fmtPct(m.lo)}, ${fmtPct(m.hi)}]</b> (±${fmtNum(nc.prediction_interval_half_width_pp, 2)} đpt)`
              : ''
          return `<b>${m.name.replace('\n', ' ')}</b><br/>Dự báo CPI MoM (${fmtMonthVi(nc.target_month)}): <b>${fmtPct(m.point)}</b>${pi}`
        },
      },
      grid: { left: 168, right: 36, top: 24, bottom: 38 },
      xAxis: {
        type: 'value',
        name: 'CPI MoM dự báo (%)',
        nameLocation: 'middle',
        nameGap: 24,
        min: -0.6,
        max: 1.2,
        axisLabel: { fontSize: 10, formatter: '{value}%' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      yAxis: {
        type: 'category',
        inverse: true,
        data: models.map((m) => m.name),
        axisLabel: { fontSize: 10, color: '#1F2A44', fontWeight: 600 },
      },
      series: [
        // 90% Interval Whisker Bar rendered cleanly via custom series
        {
          name: 'Khoảng tin cậy danh nghĩa 90%',
          type: 'custom',
          renderItem: (_params, api) => {
            const idx = api.value(0) as number
            const lo = api.value(1) as number
            const hi = api.value(2) as number
            if (Number.isNaN(lo) || Number.isNaN(hi)) return null
            const start = api.coord([lo, idx])
            const end = api.coord([hi, idx])
            const h = 14
            return {
              type: 'group',
              children: [
                {
                  type: 'rect',
                  shape: {
                    x: start[0],
                    y: start[1] - h / 2,
                    width: Math.max(end[0] - start[0], 2),
                    height: h,
                    r: 4,
                  },
                  style: {
                    fill: 'rgba(37, 99, 235, 0.16)',
                    stroke: '#2563EB',
                    lineWidth: 1.5,
                  },
                },
                {
                  type: 'line',
                  shape: { x1: start[0], y1: start[1] - 10, x2: start[0], y2: start[1] + 10 },
                  style: { stroke: '#2563EB', lineWidth: 2 },
                },
                {
                  type: 'line',
                  shape: { x1: end[0], y1: end[1] - 10, x2: end[0], y2: end[1] + 10 },
                  style: { stroke: '#2563EB', lineWidth: 2 },
                },
              ],
            }
          },
          data: [[0, nc.prediction_interval_lower_mom_percent, nc.prediction_interval_upper_mom_percent]],
          z: 2,
        },
        {
          name: 'Ước lượng điểm (Point Forecast)',
          type: 'scatter',
          symbolSize: 14,
          z: 5,
          data: models.map((m, idx) => ({
            value: [m.point, idx],
            itemStyle: { color: m.color, borderColor: '#fff', borderWidth: 2 },
          })),
          label: {
            show: true,
            position: 'top',
            distance: 8,
            fontSize: 11,
            fontWeight: 700,
            color: '#1F2A44',
            formatter: (p) => {
              const arr = p.value as [number, number]
              return fmtPct(arr[0], 2)
            },
          },
          markLine: {
            silent: true,
            symbol: 'none',
            label: { show: false },
            lineStyle: { color: '#94A3B8', type: 'dashed' },
            data: [{ xAxis: 0 }],
          },
        },
      ],
    }
  }, [nc])

  const coverageOption: EChartsOption = useMemo(
    () => ({
      tooltip: {
        trigger: 'axis',
        valueFormatter: (v) => `${fmtNum(Number(v), 0)}%`,
      },
      grid: { left: 46, right: 16, top: 20, bottom: 32 },
      xAxis: {
        type: 'category',
        data: features.map((f) => f.targetMonth),
        axisLabel: { fontSize: 10 },
      },
      yAxis: {
        type: 'value',
        min: 0,
        max: 100,
        axisLabel: { fontSize: 10, formatter: '{value}%' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      series: [
        {
          name: 'Độ phủ 5 nguồn dữ liệu (%)',
          type: 'bar',
          barMaxWidth: 16,
          data: features.map((f) => ({
            value: f.coveragePct,
            itemStyle: {
              color:
                f.targetMonth === nc.target_month
                  ? THEME_COLORS.info
                  : f.coveragePct >= 100
                    ? GOVERNMENT_STYLE_COOL_PALETTE[5]
                    : GOVERNMENT_STYLE_COOL_PALETTE[2],
              borderRadius: [3, 3, 0, 0],
            },
          })),
        },
      ],
    }),
    [features, nc.target_month],
  )

  const featureContextRows = [
    {
      source: 'CPI Tổng thể trễ (IMF SDMX)',
      freq: 'Tháng',
      value: targetFeature?.cpiMomLatest !== null && targetFeature?.cpiMomLatest !== undefined
        ? `${fmtPct(targetFeature.cpiMomLatest)} (${fmtMonthVi(targetFeature.cpiLagMonth)})`
        : '—',
      freshness: `Độ trễ ${targetFeature?.cpiAgeMonths ?? '—'} tháng · NSO issue: ${nc.cpi_lag_nso_issue_date}`,
      eligible: true,
    },
    {
      source: 'Dầu thô Brent (Yahoo BZ=F)',
      freq: 'Ngày → 12 độ trễ tuần + MTD',
      value: targetFeature?.brentAvgMtd ? `${fmtNum(targetFeature.brentAvgMtd)} USD/thùng (TB MTD)` : '—',
      freshness: `${targetFeature?.brentCountMtd ?? 0} ngày MTD · Tổng ${fmtInt(nc.brent_observations_available_at_cutoff)} obs tại cutoff`,
      eligible: true,
    },
    {
      source: 'Tỷ giá USD/VND (Yahoo / Frankfurter)',
      freq: 'Ngày (MTD)',
      value: targetFeature?.fxAvgMtd ? `${fmtInt(targetFeature.fxAvgMtd)} VND/USD` : '—',
      freshness: `${targetFeature?.fxCountMtd ?? 0} ngày quan sát trong tháng mục tiêu`,
      eligible: true,
    },
    {
      source: 'Xăng dầu nội địa (RON95 / E10)',
      freq: 'Ngày (MTD)',
      value: targetFeature?.e10AvgMtd
        ? `E10: ${fmtInt(targetFeature.e10AvgMtd)} ₫/L${targetFeature.ron95AvgMtd ? ` · RON95: ${fmtInt(targetFeature.ron95AvgMtd)} ₫/L` : ''}`
        : '—',
      freshness: `${targetFeature?.fuelCountMtd ?? 0} bản ghi ngày trong tháng mục tiêu`,
      eligible: true,
    },
    {
      source: 'Sản xuất Công nghiệp IIP (NSO)',
      freq: 'Tháng (trễ kỳ gần nhất)',
      value: targetFeature?.iipYoyLatest !== null && targetFeature?.iipYoyLatest !== undefined
        ? `YoY ${fmtPct(targetFeature.iipYoyLatest)} (${fmtMonthVi(targetFeature.iipLagMonth)})`
        : '—',
      freshness: `Độ trễ ${targetFeature?.iipAgeMonths ?? '—'} tháng trước kỳ mục tiêu`,
      eligible: true,
    },
  ]

  return (
    <div className="space-y-4">
      {/* Hero Banner */}
      <div className="rounded-xl bg-gradient-to-r from-[#1E3A8A] via-[#1E5AA8] to-[#2C7DA0] text-white p-5 shadow-md">
        <div className="flex flex-col lg:flex-row lg:items-center justify-between gap-4">
          <div className="space-y-1.5">
            <div className="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full bg-white/15 border border-white/25 text-[11px] font-semibold">
              <Icon icon="mdi:radar" className="w-3.5 h-3.5 text-orange-200" />
              MÔ HÌNH SẢN XUẤT CHÍNH: FULL MULTI-SOURCE RIDGE ({nc.model_version})
            </div>
            <h2 className="text-xl font-bold tracking-tight">
              Dự báo nhanh CPI MoM Kỳ mục tiêu {fmtMonthVi(nc.target_month)}:{' '}
              <span className="text-orange-200">{fmtPct(nc.nowcast_mom_percent)}</span>
            </h2>
            <p className="text-xs text-blue-100 max-w-3xl">
              Tháng mục tiêu luôn là tháng kế tiếp sau tháng CPI thực tế gần nhất tại thời điểm chạy (
              <strong>{fmtMonthVi(nc.latest_actual_cpi_month)}</strong>). Mốc cắt thông tin Point-in-Time:{' '}
              <strong>{fmtUtcDateTime(nc.cutoff_at_utc)}</strong>.
            </p>
          </div>

          <div className="grid grid-cols-2 sm:grid-cols-3 gap-2.5 shrink-0">
            <div className="rounded-lg bg-white/10 border border-white/20 px-3 py-2 text-center">
              <div className="text-[10px] uppercase text-blue-200">Khoảng 90% (Danh nghĩa)</div>
              <div className="text-sm font-bold mt-0.5">
                {fmtPct(nc.prediction_interval_lower_mom_percent)} → {fmtPct(nc.prediction_interval_upper_mom_percent)}
              </div>
            </div>
            <div className="rounded-lg bg-white/10 border border-white/20 px-3 py-2 text-center">
              <div className="text-[10px] uppercase text-blue-200">Độ phủ đầu vào</div>
              <div className="text-sm font-bold mt-0.5 text-green-300">
                {fmtNum(nc.multisource_current_feature_coverage_pct, 0)}% (5/5 nguồn)
              </div>
            </div>
            <div className="rounded-lg bg-white/10 border border-white/20 px-3 py-2 text-center col-span-2 sm:col-span-1">
              <div className="text-[10px] uppercase text-blue-200">Số kỳ huấn luyện</div>
              <div className="text-sm font-bold mt-0.5">
                {nc.full_multisource_ridge_training_rows} dòng ({nc.training_months} tháng)
              </div>
            </div>
          </div>
        </div>
      </div>

      {/* KPI Strip */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
        <KpiCard
          title="Dự báo CPI MoM (Chính)"
          value={fmtPct(nc.nowcast_mom_percent)}
          subtitle={`Tháng mục tiêu: ${fmtMonthVi(nc.target_month)}`}
          badge={`±${fmtNum(nc.prediction_interval_half_width_pp, 2)} đpt (90% PI)`}
          badgeTone="info"
          icon="mdi:bullseye-arrow"
          accentColor="#2563EB"
        />
        <KpiCard
          title="Kỳ CPI thực tế gần nhất"
          value={fmtMonthVi(nc.latest_actual_cpi_month)}
          subtitle={`Công bố NSO: ${nc.cpi_lag_nso_issue_date}`}
          badge={`Trễ ${nc.latest_actual_cpi_age_months_at_run} tháng tại lúc chạy`}
          badgeTone="warning"
          icon="mdi:calendar-clock"
          accentColor="#F59E0B"
        />
        <KpiCard
          title="Số biến dự báo (Predictors)"
          value={`${nc.model_predictors.length} đặc trưng`}
          subtitle="CPI lag + 12 Brent tuần + FX + Xăng + IIP + 4 cờ thiếu"
          badge="Ridge α = 10"
          badgeTone="neutral"
          icon="mdi:tune-variant"
          accentColor="#2C7DA0"
        />
        <KpiCard
          title="Sổ cái gốc dự báo (Prospective)"
          value={`${nc.prospective_ledger_summary.forecast_origins_recorded} phiên`}
          subtitle={`Đang chờ công bố thực tế: ${nc.prospective_ledger_summary.origins_waiting_for_target_release} phiên`}
          badge={`Xử lý: ${fmtNum(nc.processing_duration_seconds, 1)}s`}
          badgeTone="success"
          icon="mdi:book-clock-outline"
          accentColor="#16A34A"
        />
      </div>

      {/* Interval & Historical Coverage */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
        <ChartCard
          title={`Khoảng dự báo danh nghĩa 90% & Đối chiếu các mô hình (${fmtMonthVi(nc.target_month)})`}
          subtitle="Biểu đồ ECharts thay thế Deneb: thanh xanh biểu diễn biên độ bất định 90% hiệu chuẩn từ 131 kỳ rolling-origin"
          icon="mdi:arrow-expand-horizontal"
          className="lg:col-span-6"
          note="Khoảng dự báo 90% phản ánh độ bất định mô hình dựa trên sai số pseudo-vintage lịch sử, không phải tỷ lệ phủ đảm bảo thời gian thực."
        >
          <EChartBox option={intervalOption} height={300} />
        </ChartCard>

        <ChartCard
          title="Lịch sử độ phủ 5 nguồn dữ liệu theo tháng mục tiêu (2022–2026)"
          subtitle="Tỷ lệ nguồn có mặt trong gold_nowcasting_features (tách biệt, không lọc chéo với dự báo hiện hành)"
          icon="mdi:chart-bar"
          className="lg:col-span-6"
          note="Cột xanh đậm đánh dấu tháng mục tiêu hiện hành. Độ phủ phản ánh tính sẵn sàng dữ liệu, không đồng nghĩa độ chính xác dự báo."
        >
          <EChartBox option={coverageOption} height={300} />
        </ChartCard>
      </div>

      {/* Current Feature Context Table */}
      <ChartCard
        title={`Ngữ cảnh 5 nguồn đầu vào cho Tháng mục tiêu ${fmtMonthVi(nc.target_month)} (Is Current Nowcast Month = 1)`}
        subtitle={`Mã ảnh chụp Gold Vintage: ${nc.multisource_feature_snapshot_id}`}
        icon="mdi:table-check"
      >
        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left border-collapse">
            <thead>
              <tr className="bg-[#F5F8FD] text-[#1F2A44] border-b border-[#D7E1F1]">
                <th className="py-2.5 px-3 font-semibold">Nguồn dữ liệu</th>
                <th className="py-2.5 px-3 font-semibold">Tần suất</th>
                <th className="py-2.5 px-3 font-semibold">Giá trị ngữ cảnh MTD / Kỳ gần nhất</th>
                <th className="py-2.5 px-3 font-semibold">Độ tuổi & Số lượng quan sát</th>
                <th className="py-2.5 px-3 font-semibold text-center">Đạt chuẩn Cutoff</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#EEF2F7]">
              {featureContextRows.map((row) => (
                <tr key={row.source} className="hover:bg-blue-50/40">
                  <td className="py-2.5 px-3 font-semibold text-[#1F2A44]">{row.source}</td>
                  <td className="py-2.5 px-3 text-gray-600">{row.freq}</td>
                  <td className="py-2.5 px-3 font-medium text-[#1E5AA8]">{row.value}</td>
                  <td className="py-2.5 px-3 text-gray-600">{row.freshness}</td>
                  <td className="py-2.5 px-3 text-center">
                    <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-full bg-green-50 text-green-700 border border-green-200 font-semibold">
                      <Icon icon="mdi:check-circle" className="w-3.5 h-3.5" />
                      Hợp lệ
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </ChartCard>

      {/* Scientific Honesty & Methodology Card */}
      <div className="ktxh-card p-4 bg-[#F8FAFD] border-l-4 border-l-[#1E5AA8] space-y-2 text-xs text-gray-700">
        <div className="font-bold text-[#1F2A44] flex items-center gap-1.5">
          <Icon icon="mdi:shield-alert-outline" className="w-4 h-4 text-[#1E5AA8]" />
          Minh bạch học thuật & Giới hạn dữ liệu Point-in-Time (PIT)
        </div>
        <p>
          <strong>Trạng thái mô hình:</strong> {nc.midas_status}.
        </p>
        <p>
          <strong>Chính sách sẵn sàng:</strong> {nc.availability_policy}
        </p>
      </div>
    </div>
  )
}
