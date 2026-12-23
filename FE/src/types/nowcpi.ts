export interface MonthlyOverviewRow {
  month: string
  cpiIndex: number | null
  cpiMom: number | null
  cpiYoy: number | null
  cpiAvailableAt: string | null
  brentAvg: number | null
  brentMin: number | null
  brentMax: number | null
  brentCount: number
  fxAvg: number | null
  fxMin: number | null
  fxMax: number | null
  fxCount: number
  ron95Avg: number | null
  ron95Count: number
  e10Avg: number | null
  e10Count: number
  iipIndex: number | null
  iipYoy: number | null
}

export interface CpiComponentRow {
  seriesId: string
  code: string
  nameVi: string
  nameEn: string
  month: string
  index: number
  mom: number | null
  yoy: number | null
  availableAt: string
}

export interface MarketDailyRow {
  date: string
  brent: number | null
  fx: number | null
  ron95: number | null
  e10: number | null
}

export interface IipMonthlyRow {
  month: string
  index: number
  yoy: number | null
  availableAt: string
}

export interface NowcastFeatureRow {
  targetMonth: string
  coveragePct: number
  cpiLagMonth: string | null
  cpiAgeMonths: number | null
  cpiMomLatest: number | null
  brentAvgMtd: number | null
  brentCountMtd: number
  fxAvgMtd: number | null
  fxCountMtd: number
  ron95AvgMtd: number | null
  e10AvgMtd: number | null
  fuelCountMtd: number
  iipLagMonth: string | null
  iipAgeMonths: number | null
  iipYoyLatest: number | null
}

export interface CurrentNowcast {
  target_month: string
  target_month_basis: string
  target_is_current_calendar_month: boolean
  latest_actual_cpi_age_months_at_run: number
  cutoff_at_utc: string
  target_observation_cutoff_at_utc: string
  training_months: number
  latest_actual_cpi_month: string
  cpi_only_ridge_nowcast_mom_percent: number
  u_midas_brent_only_diagnostic_mom_percent: number
  ar_midas_ridge_nowcast_mom_percent: number
  full_multisource_ridge_nowcast_mom_percent: number
  full_multisource_ridge_training_rows: number
  full_multisource_ridge_training_origins_with_any_macro_source: number
  multisource_current_feature_coverage_pct: number
  multisource_feature_snapshot_id: string
  nowcast_mom_percent: number
  nowcast_model: string
  midas_status: string
  method: string
  evaluation_note: string
  availability_policy: string
  brent_observations_available_at_cutoff: number
  brent_latest_observation_date: string
  cpi_lag_month: string
  cpi_lag_nso_issue_date: string
  model_predictors: string[]
  prediction_interval_nominal_coverage_pct: number
  prediction_interval_lower_mom_percent: number
  prediction_interval_upper_mom_percent: number
  prediction_interval_half_width_pp: number
  prediction_interval_calibration_origins: number
  prediction_interval_status: string
  processing_duration_seconds: number
  model_version: string
  prospective_ledger_summary: {
    forecast_origins_recorded: number
    origins_with_pipeline_observed_outcome: number
    origins_waiting_for_target_release: number
    unique_target_months_scored: number
    source_release_vintages_verified: boolean
  }
}

export interface BacktestMetricRow {
  model: string
  window: string
  evaluatedMonths: number
  mae: number
  rmse: number
  directionalAccuracy: number
  smape: number | null
}

export interface BacktestPredictionRow {
  month: string
  actual: number
  fullMultisource: number | null
  arMidas: number | null
  cpiOnly: number | null
  naive: number | null
  lower90: number | null
  upper90: number | null
}

export interface FreshnessSource {
  source: string
  domain: string
  last_check_status: string
  warnings: string[]
  expected_source_frequency: string
  freshness_slo_days: number
  latest_observation_period_end: string
  observation_age_days: number
  freshness_slo_met: boolean
  changed_records_written: number
  stored_unique_records: number
}

export interface SilverQualityDomain {
  domain: string
  row_count: number
  null_or_nan_values: number
  missing_country: number
  missing_observation_date: number
  nonpositive_values: number
  duplicate_business_keys: number
  latest_observation_date: string
}

export interface AirflowTaskMetric {
  task_id: string
  terminal_instances: number
  failed_instances: number
  retried_instances: number
  failure_rate_percent: number
  retry_rate_percent: number
  duration_p50_seconds: number
  duration_p95_seconds: number
}

export interface PipelineMetrics {
  generated_at: string
  metric_slo_attainment: {
    freshness: {
      passed_sources: number
      measured_sources: number
      achievement_percent: number
    }
    dag_latency: {
      met: boolean
      target_seconds: number
      duration_seconds: number
      run_id: string
    }
    silver_integrity: {
      passed_checks: number
      measured_checks: number
      achievement_percent: number
    }
  }
  data_freshness: {
    sources: FreshnessSource[]
  }
  data_quality: {
    silver_by_domain: SilverQualityDomain[]
  }
  airflow_reliability: {
    windows: {
      '7d': { scheduled_runs: number; success_rate_percent: number; dag_duration_p50_seconds: number }
      '30d': { scheduled_runs: number; success_rate_percent: number; dag_duration_p50_seconds: number }
    }
    tasks_30d: AirflowTaskMetric[]
  }
  gold_feature_coverage: {
    feature_rows: number
    latest_target_month: string
    latest_cpi_observation_month: string
    latest_cpi_age_months: number
    fully_covered_feature_rows: number
  }
}

export interface NowcastBundle {
  dataSourceMode?: 'trino_delta_gold' | 'local_gold_replica'
  generatedAt: string
  currentNowcast: CurrentNowcast
  nowcastFeatures: NowcastFeatureRow[]
  backtestMetrics: BacktestMetricRow[]
  backtestPredictions: BacktestPredictionRow[]
  pipelineMetrics: PipelineMetrics
}
