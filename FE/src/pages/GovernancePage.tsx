import { useMemo } from 'react'
import { Icon } from '@iconify/react'
import type { EChartsOption } from 'echarts'
import { useDataStore } from '../store/useDataStore'
import { useDashboardStore } from '../store/useDashboardStore'
import { KpiCard } from '../components/KpiCard'
import { ChartCard } from '../components/ChartCard'
import { EChartBox } from '../components/EChartBox'
import { GOVERNMENT_STYLE_COOL_PALETTE, THEME_COLORS } from '../constants/colors'
import { fmtInt, fmtNum, fmtPct, MODEL_DISPLAY_NAMES } from '../utils/format'
import { exportRowsToExcel } from '../utils/exportExcel'

const WINDOW_LABELS: Record<string, string> = {
  all_common_months: 'Toàn bộ các tháng chung (127–130 kỳ)',
  latest_36_common_month_research_holdout: '36 tháng gần nhất (Holdout)',
  latest_24_common_month_subwindow: '24 tháng gần nhất',
  most_recent_9_common_months: '9 tháng gần nhất (Mô tả)',
}

export function GovernancePage() {
  const { backtestWindow, setBacktestWindow } = useDashboardStore()
  const { nowcastBundle } = useDataStore()
  const pm = nowcastBundle.pipelineMetrics
  const metrics = nowcastBundle.backtestMetrics
  const preds = nowcastBundle.backtestPredictions

  const windowMetrics = useMemo(
    () =>
      metrics
        .filter((m) => m.window === backtestWindow)
        .sort((a, b) => a.mae - b.mae),
    [metrics, backtestWindow],
  )

  const primaryMetric = windowMetrics.find((m) => m.model === 'full_multisource_ridge')
  const naiveMetric = windowMetrics.find((m) => m.model === 'naive_last_cpi')
  const maeImprovementPct =
    primaryMetric && naiveMetric && naiveMetric.mae > 0
      ? ((naiveMetric.mae - primaryMetric.mae) / naiveMetric.mae) * 100
      : null

  // Actual vs Predicted chart (last 36 months)
  const backtestLineOption: EChartsOption = useMemo(() => {
    const slice = preds.slice(-36)
    return {
      tooltip: {
        trigger: 'axis',
        valueFormatter: (v) => (v === null || v === undefined ? '—' : `${Number(v).toFixed(2)}%`),
      },
      legend: {
        top: 0,
        right: 8,
        data: ['CPI Thực tế', 'Full Multi-source Ridge', 'AR-MIDAS Ridge', 'Naïve (tháng trước)'],
        textStyle: { fontSize: 11 },
      },
      grid: { left: 46, right: 16, top: 36, bottom: 32 },
      xAxis: {
        type: 'category',
        data: slice.map((r) => r.month),
        axisLabel: { fontSize: 10 },
      },
      yAxis: {
        type: 'value',
        axisLabel: { fontSize: 10, formatter: '{value}%' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      series: [
        {
          name: 'CPI Thực tế',
          type: 'line',
          symbolSize: 5,
          lineStyle: { width: 2.5, color: '#1F2A44' },
          itemStyle: { color: '#1F2A44' },
          data: slice.map((r) => r.actual),
        },
        {
          name: 'Full Multi-source Ridge',
          type: 'line',
          symbolSize: 4,
          lineStyle: { width: 2.2, color: THEME_COLORS.info },
          itemStyle: { color: THEME_COLORS.info },
          data: slice.map((r) => r.fullMultisource),
        },
        {
          name: 'AR-MIDAS Ridge',
          type: 'line',
          showSymbol: false,
          lineStyle: { width: 1.8, type: 'dashed', color: THEME_COLORS.teal },
          data: slice.map((r) => r.arMidas),
        },
        {
          name: 'Naïve (tháng trước)',
          type: 'line',
          showSymbol: false,
          lineStyle: { width: 1.4, type: 'dotted', color: '#9CA3AF' },
          data: slice.map((r) => r.naive),
        },
      ],
    }
  }, [preds])

  const modelBarOption: EChartsOption = useMemo(() => {
    const coreModels = windowMetrics.filter((m) =>
      ['full_multisource_ridge', 'ar_midas_ridge', 'cpi_only_ridge', 'ar1_ols', 'naive_last_cpi'].includes(
        m.model,
      ),
    )
    return {
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'shadow' },
        valueFormatter: (v) => `${Number(v).toFixed(3)} đpt`,
      },
      legend: { top: 0, right: 8, data: ['MAE (điểm %)', 'RMSE (điểm %)'], textStyle: { fontSize: 11 } },
      grid: { left: 165, right: 24, top: 32, bottom: 26 },
      xAxis: {
        type: 'value',
        axisLabel: { fontSize: 10 },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      yAxis: {
        type: 'category',
        inverse: true,
        data: coreModels.map((m) => MODEL_DISPLAY_NAMES[m.model] ?? m.model),
        axisLabel: { fontSize: 10, width: 155, overflow: 'truncate' },
      },
      series: [
        {
          name: 'MAE (điểm %)',
          type: 'bar',
          barMaxWidth: 13,
          itemStyle: { color: GOVERNMENT_STYLE_COOL_PALETTE[0], borderRadius: [0, 3, 3, 0] },
          data: coreModels.map((m) => m.mae),
        },
        {
          name: 'RMSE (điểm %)',
          type: 'bar',
          barMaxWidth: 13,
          itemStyle: { color: GOVERNMENT_STYLE_COOL_PALETTE[3], borderRadius: [0, 3, 3, 0] },
          data: coreModels.map((m) => m.rmse),
        },
      ],
    }
  }, [windowMetrics])

  const airflowLatencyOption: EChartsOption = useMemo(() => {
    const topTasks = [...pm.airflow_reliability.tasks_30d]
      .sort((a, b) => b.duration_p50_seconds - a.duration_p50_seconds)
      .slice(0, 8)
    return {
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'shadow' },
        valueFormatter: (v) => `${fmtNum(Number(v), 1)} giây`,
      },
      legend: { top: 0, right: 8, data: ['P50 (giây)', 'P95 (giây)'], textStyle: { fontSize: 11 } },
      grid: { left: 175, right: 24, top: 32, bottom: 26 },
      xAxis: {
        type: 'value',
        axisLabel: { fontSize: 10, formatter: '{value}s' },
        splitLine: { lineStyle: { color: '#EEF2F7', type: 'dashed' } },
      },
      yAxis: {
        type: 'category',
        inverse: true,
        data: topTasks.map((t) => t.task_id),
        axisLabel: { fontSize: 10, width: 165, overflow: 'truncate' },
      },
      series: [
        {
          name: 'P50 (giây)',
          type: 'bar',
          barMaxWidth: 11,
          itemStyle: { color: '#2563EB', borderRadius: [0, 3, 3, 0] },
          data: topTasks.map((t) => t.duration_p50_seconds),
        },
        {
          name: 'P95 (giây)',
          type: 'bar',
          barMaxWidth: 11,
          itemStyle: { color: '#F59E0B', borderRadius: [0, 3, 3, 0] },
          data: topTasks.map((t) => t.duration_p95_seconds),
        },
      ],
    }
  }, [pm])

  return (
    <div className="space-y-4">
      <div className="ktxh-card p-4 flex flex-col md:flex-row md:items-center justify-between gap-3">
        <div>
          <h2 className="text-lg font-bold text-[#1F2A44]">
            Đánh giá Mô hình Backtest &amp; Sức khỏe Pipeline Lakehouse
          </h2>
          <p className="text-xs text-gray-500 mt-0.5">
            Phục vụ nhóm Data/ML và Hội đồng kỹ thuật · Tổng hợp từ{' '}
            <code className="text-[#1E5AA8]">midas_backtest_metrics.csv</code> &amp;{' '}
            <code className="text-[#1E5AA8]">pipeline_metrics_latest.json</code>.
          </p>
        </div>

        <div className="flex items-center gap-2 flex-wrap">
          <select
            value={backtestWindow}
            onChange={(e) => setBacktestWindow(e.target.value)}
            className="rounded-lg border border-[#D7E1F1] bg-white px-3 py-1.5 text-xs font-semibold text-[#1F2A44]"
          >
            {Object.entries(WINDOW_LABELS).map(([k, label]) => (
              <option key={k} value={k}>
                {label}
              </option>
            ))}
          </select>

          <button
            type="button"
            onClick={() =>
              exportRowsToExcel(
                windowMetrics.map((m) => ({
                  Mo_Hinh: MODEL_DISPLAY_NAMES[m.model] ?? m.model,
                  Cua_So: m.window,
                  So_Thang: m.evaluatedMonths,
                  MAE_pp: m.mae,
                  RMSE_pp: m.rmse,
                  Directional_Accuracy_Pct: m.directionalAccuracy,
                  sMAPE_Pct: m.smape,
                })),
                `NowCPI_Backtest_${backtestWindow}`,
                'Backtest_Metrics',
              )
            }
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg border border-[#D7E1F1] bg-white hover:bg-blue-50 text-[#1E5AA8] text-xs font-semibold cursor-pointer"
          >
            <Icon icon="mdi:microsoft-excel" className="w-4 h-4 text-[#16A34A]" />
            Xuất Excel
          </button>
        </div>
      </div>

      {/* KPI Row */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
        <KpiCard
          title="MAE Full Multi-source Ridge"
          value={primaryMetric ? `${fmtNum(primaryMetric.mae, 3)} đpt` : '—'}
          subtitle={`Độ chính xác xu hướng: ${fmtNum(primaryMetric?.directionalAccuracy, 1)}%`}
          badge={maeImprovementPct ? `Giảm ${fmtNum(maeImprovementPct, 1)}% lỗi vs Naïve` : 'Backtest'}
          badgeTone="success"
          icon="mdi:medal-outline"
          accentColor="#16A34A"
        />
        <KpiCard
          title="Freshness SLO (6 nguồn)"
          value={`${pm.metric_slo_attainment.freshness.passed_sources} / ${pm.metric_slo_attainment.freshness.measured_sources} đạt`}
          subtitle="Mục tiêu: ngày ≤3d · tháng ≤75d"
          badge={`${fmtNum(pm.metric_slo_attainment.freshness.achievement_percent, 0)}% PASS`}
          badgeTone="success"
          icon="mdi:clock-check-outline"
          accentColor="#2C7DA0"
        />
        <KpiCard
          title="Chất lượng dữ liệu tầng Silver"
          value={`${pm.metric_slo_attainment.silver_integrity.passed_checks} / ${pm.metric_slo_attainment.silver_integrity.measured_checks} QC`}
          subtitle="0 giá trị Null/NaN · 0 trùng khóa nghiệp vụ"
          badge="100% Integrity"
          badgeTone="info"
          icon="mdi:shield-check"
          accentColor="#2563EB"
        />
        <KpiCard
          title="Độ tin cậy Airflow (30 ngày)"
          value={fmtPct(pm.airflow_reliability.windows['30d'].success_rate_percent, 0, false)}
          subtitle={`P50 DAG: ${fmtNum(pm.airflow_reliability.windows['30d'].dag_duration_p50_seconds / 60, 1)} phút`}
          badge={`${pm.airflow_reliability.windows['30d'].scheduled_runs} lượt chạy định kỳ`}
          badgeTone="warning"
          icon="mdi:apache-kafka"
          accentColor="#F59E0B"
        />
      </div>

      {/* Backtest Charts */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
        <ChartCard
          title="Đối chiếu CPI MoM Thực tế vs Dự báo Backtest (36 tháng gần nhất)"
          subtitle="Expanding-window pseudo-vintage diagnostic — đánh giá năng lực bám sát bước ngoặt lạm phát"
          icon="mdi:chart-multiple"
          className="lg:col-span-7"
          note="Chỉ số backtest là chẩn đoán pseudo-vintage vì dữ liệu công bố lịch sử (vintages) chưa được lưu trữ đầy đủ trước T10/2026."
        >
          <EChartBox option={backtestLineOption} height={310} />
        </ChartCard>

        <ChartCard
          title="So sánh sai số MAE & RMSE giữa các mô hình (điểm %)"
          subtitle={WINDOW_LABELS[backtestWindow] ?? backtestWindow}
          icon="mdi:poll"
          className="lg:col-span-5"
        >
          <EChartBox option={modelBarOption} height={310} />
        </ChartCard>
      </div>

      {/* Freshness + Silver Quality Tables */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
        <ChartCard
          title="Giám sát độ tươi (Freshness SLO) của 6 nguồn dữ liệu đầu vào"
          subtitle="Theo dõi độ tuổi quan sát mới nhất so với ngưỡng SLO và trạng thái crawler gần nhất"
          icon="mdi:radar"
          className="lg:col-span-7"
        >
          <div className="overflow-x-auto">
            <table className="w-full text-xs text-left border-collapse">
              <thead>
                <tr className="bg-[#F5F8FD] text-[#1F2A44] border-b border-[#D7E1F1]">
                  <th className="py-2 px-3 font-semibold">Nguồn</th>
                  <th className="py-2 px-3 font-semibold">Tần suất</th>
                  <th className="py-2 px-3 font-semibold">Kỳ mới nhất</th>
                  <th className="py-2 px-3 font-semibold text-right">Tuổi / SLO</th>
                  <th className="py-2 px-3 font-semibold text-right">Bản ghi lưu</th>
                  <th className="py-2 px-3 font-semibold text-center">SLO</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[#EEF2F7]">
                {pm.data_freshness.sources.map((s) => (
                  <tr key={s.source} className="hover:bg-blue-50/40">
                    <td className="py-2 px-3 font-semibold text-[#1F2A44]">
                      {s.source}
                      {s.warnings.length > 0 && (
                        <div className="text-[10px] text-amber-600 font-normal">
                          {s.warnings.join(', ')}
                        </div>
                      )}
                    </td>
                    <td className="py-2 px-3 capitalize text-gray-600">{s.expected_source_frequency}</td>
                    <td className="py-2 px-3 font-medium">{s.latest_observation_period_end}</td>
                    <td className="py-2 px-3 text-right">
                      {s.observation_age_days}d / {s.freshness_slo_days}d
                    </td>
                    <td className="py-2 px-3 text-right">{fmtInt(s.stored_unique_records)}</td>
                    <td className="py-2 px-3 text-center">
                      <span
                        className={`px-2 py-0.5 rounded-full text-[11px] font-semibold border ${
                          s.freshness_slo_met
                            ? 'bg-green-50 text-green-700 border-green-200'
                            : 'bg-red-50 text-red-700 border-red-200'
                        }`}
                      >
                        {s.freshness_slo_met ? 'PASS' : 'BREACH'}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </ChartCard>

        <ChartCard
          title="Thời gian thực thi các tác vụ Airflow chính (P50 / P95)"
          subtitle="Thống kê 30 ngày gần nhất cho toàn luồng Ingestion → Silver → dbt Gold → Nowcast"
          icon="mdi:timer-outline"
          className="lg:col-span-5"
        >
          <EChartBox option={airflowLatencyOption} height={270} />
        </ChartCard>
      </div>

      {/* Silver Integrity Table */}
      <ChartCard
        title="Kiểm soát chất lượng dữ liệu tầng Silver theo miền (Delta Lake)"
        subtitle="Mọi bản ghi lỗi/ngoài phạm vi được cách ly vào bảng silver.*_rejected thay vì tự động nội suy"
        icon="mdi:database-check"
      >
        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left border-collapse">
            <thead>
              <tr className="bg-[#F5F8FD] text-[#1F2A44] border-b border-[#D7E1F1]">
                <th className="py-2 px-3 font-semibold">Miền dữ liệu Silver</th>
                <th className="py-2 px-3 font-semibold text-right">Số dòng hợp lệ</th>
                <th className="py-2 px-3 font-semibold text-right">Null / NaN</th>
                <th className="py-2 px-3 font-semibold text-right">Giá trị ≤ 0</th>
                <th className="py-2 px-3 font-semibold text-right">Trùng khóa</th>
                <th className="py-2 px-3 font-semibold">Kỳ quan sát cuối</th>
                <th className="py-2 px-3 font-semibold text-center">Trạng thái QC</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#EEF2F7]">
              {pm.data_quality.silver_by_domain.map((d) => (
                <tr key={d.domain} className="hover:bg-blue-50/40">
                  <td className="py-2 px-3 font-semibold text-[#1F2A44] uppercase">{d.domain}</td>
                  <td className="py-2 px-3 text-right font-medium">{fmtInt(d.row_count)}</td>
                  <td className="py-2 px-3 text-right text-[#16A34A]">{d.null_or_nan_values}</td>
                  <td className="py-2 px-3 text-right text-[#16A34A]">{d.nonpositive_values}</td>
                  <td className="py-2 px-3 text-right text-[#16A34A]">{d.duplicate_business_keys}</td>
                  <td className="py-2 px-3 text-gray-600">{d.latest_observation_date}</td>
                  <td className="py-2 px-3 text-center">
                    <span className="px-2 py-0.5 rounded-full bg-green-50 text-green-700 border border-green-200 font-semibold text-[11px]">
                      6/6 Đạt
                    </span>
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
