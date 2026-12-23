"""Pull dashboard datasets directly from NowCPI's Gold layer via Trino (delta.gold).

Queries:
  - delta.gold.gold_powerbi_monthly_overview
  - delta.gold.gold_powerbi_cpi_components
  - delta.gold.gold_powerbi_market_daily
  - delta.gold.gold_iip_monthly
  - delta.gold.gold_nowcasting_features

Also attaches forecasting/outputs/midas_current_nowcast.json, backtest CSVs,
and workspace/pipeline-audit/reports/pipeline_metrics_latest.json.

Requires Trino reachable at TRINO_HOST:TRINO_PORT (default localhost:8080).
"""

from __future__ import annotations

import csv
import json
import math
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FORECAST_OUT = ROOT / "forecasting" / "outputs"
AUDIT_REPORTS = ROOT / "workspace" / "pipeline-audit" / "reports"
OUT_DIR = ROOT / "FE" / "src" / "data"

TRINO_HOST = os.getenv("TRINO_HOST", "localhost")
TRINO_PORT = int(os.getenv("TRINO_PORT", "8080"))
TRINO_USER = os.getenv("TRINO_USER", "nowcpi")
TRINO_CATALOG = os.getenv("TRINO_CATALOG", "delta")
TRINO_SCHEMA = os.getenv("TRINO_SCHEMA", "gold")

COICOP_VI_MAP = {
    "cpi_component_cp01": ("CP01", "Lương thực & đồ uống không cồn"),
    "cpi_component_cp02": ("CP02", "Đồ uống có cồn & thuốc lá"),
    "cpi_component_cp03": ("CP03", "May mặc, mũ nón & giày dép"),
    "cpi_component_cp04": ("CP04", "Nhà ở, điện, nước & VLXD"),
    "cpi_component_cp05": ("CP05", "Thiết bị & đồ dùng gia đình"),
    "cpi_component_cp06": ("CP06", "Thuốc & dịch vụ y tế"),
    "cpi_component_cp07": ("CP07", "Giao thông"),
    "cpi_component_cp08": ("CP08", "Bưu chính viễn thông"),
    "cpi_component_cp09": ("CP09", "Văn hóa, giải trí & du lịch"),
    "cpi_component_cp10": ("CP10", "Giáo dục"),
    "cpi_component_cp11": ("CP11", "Hàng ăn & dịch vụ ăn uống"),
    "cpi_component_cp12": ("CP12", "Hàng hóa & dịch vụ khác"),
}


def safe_float(val) -> float | None:
    if val is None or val == "":
        return None
    try:
        n = float(val)
        return None if (math.isnan(n) or math.isinf(n)) else n
    except (ValueError, TypeError):
        return None


def trino_query(sql: str, timeout: int = 15) -> list[dict]:
    url = f"http://{TRINO_HOST}:{TRINO_PORT}/v1/statement"
    req = urllib.request.Request(
        url,
        data=sql.encode("utf-8"),
        method="POST",
        headers={
            "X-Trino-User": TRINO_USER,
            "X-Trino-Catalog": TRINO_CATALOG,
            "X-Trino-Schema": TRINO_SCHEMA,
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))

    columns: list[str] = []
    rows: list[list] = []

    while True:
        if "error" in payload:
            raise RuntimeError(f"Trino SQL error: {payload['error'].get('message')}")
        if not columns and payload.get("columns"):
            columns = [c["name"] for c in payload["columns"]]
        if payload.get("data"):
            rows.extend(payload["data"])
        next_uri = payload.get("nextUri")
        if not next_uri:
            break
        time.sleep(0.05)
        with urllib.request.urlopen(next_uri, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))

    return [dict(zip(columns, r)) for r in rows]


def main() -> int:
    stdout_mode = "--stdout" in sys.argv
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if not stdout_mode:
        print(f"Connecting to Trino Gold layer at http://{TRINO_HOST}:{TRINO_PORT} ({TRINO_CATALOG}.{TRINO_SCHEMA})...")

    try:
        trino_query("SELECT 1", timeout=3)
    except Exception as exc:
        print(f"ERROR: Cannot connect to Trino ({exc}). Make sure Docker services (minio, hive-metastore, trino) are running.", file=sys.stderr)
        return 1

    # 1. gold_powerbi_monthly_overview + gold_iip_monthly
    overview_raw = trino_query(
        """
        SELECT
            substr(cast(month_start as varchar), 1, 7) AS month,
            cpi_headline,
            cpi_headline_mom_percent,
            cpi_headline_yoy_percent,
            cast(cpi_available_at as varchar) AS cpi_available_at,
            brent_usd_per_barrel_avg,
            brent_usd_per_barrel_min,
            brent_usd_per_barrel_max,
            brent_observation_count,
            vnd_per_usd_avg,
            vnd_per_usd_min,
            vnd_per_usd_max,
            fx_observation_count,
            ron95_vnd_per_liter_avg,
            e10_ron95_vnd_per_liter_avg,
            fuel_observation_count
        FROM delta.gold.gold_powerbi_monthly_overview
        ORDER BY month_start ASC
        """
    )

    iip_raw = trino_query(
        """
        SELECT
            substr(cast(month_start as varchar), 1, 7) AS month,
            iip_index,
            iip_yoy_growth_percent,
            cast(available_at as varchar) AS available_at
        FROM delta.gold.gold_iip_monthly
        ORDER BY month_start ASC
        """
    )
    iip_rows = [
        {
            "month": r["month"],
            "index": round(float(r["iip_index"]), 2),
            "yoy": round(float(r["iip_yoy_growth_percent"]), 3)
            if safe_float(r["iip_yoy_growth_percent"]) is not None
            else None,
            "availableAt": r["available_at"] or "",
        }
        for r in iip_raw
        if safe_float(r["iip_index"]) is not None
    ]
    iip_by_month = {r["month"]: r for r in iip_rows}

    # Fuel per-product daily counts from gold_powerbi_market_daily
    market_raw = trino_query(
        """
        SELECT
            cast(observation_date as varchar) AS observation_date,
            indicator_key,
            indicator_value
        FROM delta.gold.gold_powerbi_market_daily
        WHERE observation_date >= DATE '2022-01-01'
        ORDER BY observation_date ASC
        """
    )
    daily_pivot: dict[str, dict] = {}
    fuel_counts: dict[str, dict[str, int]] = {}
    for r in market_raw:
        d = r["observation_date"][:10]
        k = r["indicator_key"]
        v = safe_float(r["indicator_value"])
        if d not in daily_pivot:
            daily_pivot[d] = {"date": d, "brent": None, "fx": None, "ron95": None, "e10": None}
        if k == "brent_oil":
            daily_pivot[d]["brent"] = round(v, 2) if v is not None else None
        elif k == "usd_vnd":
            daily_pivot[d]["fx"] = round(v, 2) if v is not None else None
        elif k == "ron95":
            daily_pivot[d]["ron95"] = round(v, 0) if v is not None else None
            fuel_counts.setdefault(d[:7], {"ron95": 0, "e10": 0})["ron95"] += 1
        elif k == "e10_ron95":
            daily_pivot[d]["e10"] = round(v, 0) if v is not None else None
            fuel_counts.setdefault(d[:7], {"ron95": 0, "e10": 0})["e10"] += 1

    market_daily = [daily_pivot[d] for d in sorted(daily_pivot)]

    monthly_overview = []
    for r in overview_raw:
        ym = r["month"]
        iip = iip_by_month.get(ym)
        fc = fuel_counts.get(ym, {"ron95": 0, "e10": 0})
        monthly_overview.append(
            {
                "month": ym,
                "cpiIndex": round(float(r["cpi_headline"]), 4) if safe_float(r["cpi_headline"]) is not None else None,
                "cpiMom": round(float(r["cpi_headline_mom_percent"]), 4) if safe_float(r["cpi_headline_mom_percent"]) is not None else None,
                "cpiYoy": round(float(r["cpi_headline_yoy_percent"]), 4) if safe_float(r["cpi_headline_yoy_percent"]) is not None else None,
                "cpiAvailableAt": r["cpi_available_at"],
                "brentAvg": round(float(r["brent_usd_per_barrel_avg"]), 2) if safe_float(r["brent_usd_per_barrel_avg"]) is not None else None,
                "brentMin": round(float(r["brent_usd_per_barrel_min"]), 2) if safe_float(r["brent_usd_per_barrel_min"]) is not None else None,
                "brentMax": round(float(r["brent_usd_per_barrel_max"]), 2) if safe_float(r["brent_usd_per_barrel_max"]) is not None else None,
                "brentCount": int(r["brent_observation_count"] or 0),
                "fxAvg": round(float(r["vnd_per_usd_avg"]), 2) if safe_float(r["vnd_per_usd_avg"]) is not None else None,
                "fxMin": round(float(r["vnd_per_usd_min"]), 2) if safe_float(r["vnd_per_usd_min"]) is not None else None,
                "fxMax": round(float(r["vnd_per_usd_max"]), 2) if safe_float(r["vnd_per_usd_max"]) is not None else None,
                "fxCount": int(r["fx_observation_count"] or 0),
                "ron95Avg": round(float(r["ron95_vnd_per_liter_avg"]), 2) if safe_float(r["ron95_vnd_per_liter_avg"]) is not None else None,
                "ron95Count": fc["ron95"],
                "e10Avg": round(float(r["e10_ron95_vnd_per_liter_avg"]), 2) if safe_float(r["e10_ron95_vnd_per_liter_avg"]) is not None else None,
                "e10Count": fc["e10"],
                "iipIndex": iip["index"] if iip else None,
                "iipYoy": iip["yoy"] if iip else None,
            }
        )

    # 2. gold_powerbi_cpi_components
    comp_raw = trino_query(
        """
        SELECT
            series_id,
            component_name,
            substr(cast(month_start as varchar), 1, 7) AS month,
            component_index,
            component_mom_percent,
            component_yoy_percent,
            cast(available_at as varchar) AS available_at
        FROM delta.gold.gold_powerbi_cpi_components
        WHERE month_start >= DATE '2020-01-01'
        ORDER BY month_start ASC, series_id ASC
        """
    )
    cpi_components = []
    for r in comp_raw:
        sid = r["series_id"]
        code, name_vi = COICOP_VI_MAP.get(sid, (sid.upper(), r["component_name"] or sid))
        cpi_components.append(
            {
                "seriesId": sid,
                "code": code,
                "nameVi": name_vi,
                "nameEn": r["component_name"] or sid,
                "month": r["month"],
                "index": round(float(r["component_index"]), 3),
                "mom": round(float(r["component_mom_percent"]), 3) if safe_float(r["component_mom_percent"]) is not None else None,
                "yoy": round(float(r["component_yoy_percent"]), 3) if safe_float(r["component_yoy_percent"]) is not None else None,
                "availableAt": r["available_at"] or "",
            }
        )

    # 3. gold_nowcasting_features
    feat_raw = trino_query(
        """
        SELECT
            substr(cast(target_month as varchar), 1, 7) AS target_month,
            feature_source_coverage_pct,
            substr(cast(cpi_observation_month as varchar), 1, 7) AS cpi_observation_month,
            cpi_observation_age_months,
            cpi_headline_mom_latest,
            brent_usd_per_barrel_avg_mtd,
            brent_observation_count_mtd,
            vnd_per_usd_avg_mtd,
            fx_observation_count_mtd,
            fuel_ron95_vnd_per_liter_avg_mtd,
            fuel_e10_ron95_vnd_per_liter_avg_mtd,
            fuel_observation_count_mtd,
            substr(cast(iip_observation_month as varchar), 1, 7) AS iip_observation_month,
            iip_observation_age_months,
            iip_yoy_growth_latest_prior_month
        FROM delta.gold.gold_nowcasting_features
        WHERE target_month >= DATE '2022-01-01'
        ORDER BY target_month ASC
        """
    )
    nowcast_features = [
        {
            "targetMonth": r["target_month"],
            "coveragePct": round(float(r["feature_source_coverage_pct"]), 1) if safe_float(r["feature_source_coverage_pct"]) is not None else 0.0,
            "cpiLagMonth": r["cpi_observation_month"],
            "cpiAgeMonths": int(r["cpi_observation_age_months"]) if r["cpi_observation_age_months"] is not None else None,
            "cpiMomLatest": round(float(r["cpi_headline_mom_latest"]), 4) if safe_float(r["cpi_headline_mom_latest"]) is not None else None,
            "brentAvgMtd": round(float(r["brent_usd_per_barrel_avg_mtd"]), 2) if safe_float(r["brent_usd_per_barrel_avg_mtd"]) is not None else None,
            "brentCountMtd": int(r["brent_observation_count_mtd"] or 0),
            "fxAvgMtd": round(float(r["vnd_per_usd_avg_mtd"]), 2) if safe_float(r["vnd_per_usd_avg_mtd"]) is not None else None,
            "fxCountMtd": int(r["fx_observation_count_mtd"] or 0),
            "ron95AvgMtd": round(float(r["fuel_ron95_vnd_per_liter_avg_mtd"]), 2) if safe_float(r["fuel_ron95_vnd_per_liter_avg_mtd"]) is not None else None,
            "e10AvgMtd": round(float(r["fuel_e10_ron95_vnd_per_liter_avg_mtd"]), 2) if safe_float(r["fuel_e10_ron95_vnd_per_liter_avg_mtd"]) is not None else None,
            "fuelCountMtd": int(r["fuel_observation_count_mtd"] or 0),
            "iipLagMonth": r["iip_observation_month"],
            "iipAgeMonths": int(r["iip_observation_age_months"]) if r["iip_observation_age_months"] is not None else None,
            "iipYoyLatest": round(float(r["iip_yoy_growth_latest_prior_month"]), 3) if safe_float(r["iip_yoy_growth_latest_prior_month"]) is not None else None,
        }
        for r in feat_raw
    ]

    # Attach forecasting outputs & pipeline audit
    current_nowcast = json.loads((FORECAST_OUT / "midas_current_nowcast.json").read_text(encoding="utf-8"))
    backtest_metrics = []
    with open(FORECAST_OUT / "midas_backtest_metrics.csv", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            backtest_metrics.append(
                {
                    "model": row["model"],
                    "window": row["evaluation_window"],
                    "evaluatedMonths": int(float(row["evaluated_months"])),
                    "mae": round(float(row["mae_pp"]), 4),
                    "rmse": round(float(row["rmse_pp"]), 4),
                    "directionalAccuracy": round(float(row["directional_accuracy_pct"]), 2),
                    "smape": round(float(row["smape_pct"]), 2) if safe_float(row.get("smape_pct")) is not None else None,
                }
            )
    backtest_predictions = []
    with open(FORECAST_OUT / "midas_backtest_predictions.csv", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            actual = safe_float(row.get("actual_cpi_mom_percent"))
            if actual is None:
                continue
            backtest_predictions.append(
                {
                    "month": row["target_month"][:7],
                    "actual": round(actual, 4),
                    "fullMultisource": round(float(row["full_multisource_ridge"]), 4) if safe_float(row.get("full_multisource_ridge")) is not None else None,
                    "arMidas": round(float(row["ar_midas_ridge"]), 4) if safe_float(row.get("ar_midas_ridge")) is not None else None,
                    "cpiOnly": round(float(row["cpi_only_ridge"]), 4) if safe_float(row.get("cpi_only_ridge")) is not None else None,
                    "naive": round(float(row["naive_last_cpi"]), 4) if safe_float(row.get("naive_last_cpi")) is not None else None,
                    "lower90": round(float(row["full_multisource_ridge_interval_lower_90"]), 4) if safe_float(row.get("full_multisource_ridge_interval_lower_90")) is not None else None,
                    "upper90": round(float(row["full_multisource_ridge_interval_upper_90"]), 4) if safe_float(row.get("full_multisource_ridge_interval_upper_90")) is not None else None,
                }
            )
    pipeline_metrics = json.loads((AUDIT_REPORTS / "pipeline_metrics_latest.json").read_text(encoding="utf-8"))

    nowcast_bundle = {
        "dataSourceMode": "trino_delta_gold",
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "currentNowcast": current_nowcast,
        "nowcastFeatures": nowcast_features,
        "backtestMetrics": backtest_metrics,
        "backtestPredictions": backtest_predictions,
        "pipelineMetrics": pipeline_metrics,
    }

    if stdout_mode:
        sys.stdout.reconfigure(encoding="utf-8")
        print(
            json.dumps(
                {
                    "ok": True,
                    "monthlyOverview": monthly_overview,
                    "cpiComponents": cpi_components,
                    "marketDaily": market_daily,
                    "iipMonthly": iip_rows,
                    "nowcastBundle": nowcast_bundle,
                },
                ensure_ascii=False,
            )
        )
        return 0

    (OUT_DIR / "monthlyOverview.json").write_text(json.dumps(monthly_overview, ensure_ascii=False), encoding="utf-8")
    (OUT_DIR / "cpiComponents.json").write_text(json.dumps(cpi_components, ensure_ascii=False), encoding="utf-8")
    (OUT_DIR / "marketDaily.json").write_text(json.dumps(market_daily, ensure_ascii=False), encoding="utf-8")
    (OUT_DIR / "iipMonthly.json").write_text(json.dumps(iip_rows, ensure_ascii=False), encoding="utf-8")
    (OUT_DIR / "nowcastBundle.json").write_text(json.dumps(nowcast_bundle, ensure_ascii=False), encoding="utf-8")

    print(
        f"SUCCESS: Synced directly from Trino delta.gold -> "
        f"monthlyOverview={len(monthly_overview)}, cpiComponents={len(cpi_components)}, "
        f"marketDaily={len(market_daily)}, iipMonthly={len(iip_rows)}, "
        f"nowcastFeatures={len(nowcast_features)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
