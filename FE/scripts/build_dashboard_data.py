"""Build static JSON marts for the NowCPI FE Dashboard prototype from real project data.

Reads raw ingestion JSON batches under data/raw/, forecasting outputs under
forecasting/outputs/, and pipeline audit metrics under workspace/pipeline-audit/reports/
and outputs Gold-aligned JSON files into FE/src/data/.
"""

from __future__ import annotations

import csv
import glob
import json
import math
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA_RAW = ROOT / "data" / "raw"
FORECAST_OUT = ROOT / "forecasting" / "outputs"
AUDIT_REPORTS = ROOT / "workspace" / "pipeline-audit" / "reports"
OUT_DIR = ROOT / "FE" / "src" / "data"

COICOP_LABELS = {
    "cpi_component_cp01": ("CP01", "Lương thực & đồ uống không cồn", "Food & Non-Alcoholic Beverages"),
    "cpi_component_cp02": ("CP02", "Đồ uống có cồn & thuốc lá", "Alcoholic Beverages & Tobacco"),
    "cpi_component_cp03": ("CP03", "May mặc, mũ nón & giày dép", "Clothing & Footwear"),
    "cpi_component_cp04": ("CP04", "Nhà ở, điện, nước & VLXD", "Housing, Water & Utilities"),
    "cpi_component_cp05": ("CP05", "Thiết bị & đồ dùng gia đình", "Household Furnishings"),
    "cpi_component_cp06": ("CP06", "Thuốc & dịch vụ y tế", "Health"),
    "cpi_component_cp07": ("CP07", "Giao thông", "Transport"),
    "cpi_component_cp08": ("CP08", "Bưu chính viễn thông", "Communication"),
    "cpi_component_cp09": ("CP09", "Văn hóa, giải trí & du lịch", "Recreation & Culture"),
    "cpi_component_cp10": ("CP10", "Giáo dục", "Education"),
    "cpi_component_cp11": ("CP11", "Hàng ăn & dịch vụ ăn uống", "Restaurants & Hotels"),
    "cpi_component_cp12": ("CP12", "Hàng hóa & dịch vụ khác", "Misc. Goods & Services"),
}


def load_batches(folder_name: str) -> list[dict]:
    folder = DATA_RAW / folder_name
    records: list[dict] = []
    for path in sorted(glob.glob(str(folder / "*.json"))):
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            records.extend(data)
    return records


def safe_float(val) -> float | None:
    if val is None or val == "":
        return None
    try:
        num = float(val)
        return None if (math.isnan(num) or math.isinf(num)) else num
    except (ValueError, TypeError):
        return None


def norm_date(period: str) -> str | None:
    if not period:
        return None
    s = str(period).strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    if len(s) == 7 and s[4] == "-":
        return f"{s}-01"
    return None


def norm_month(period: str) -> str | None:
    d = norm_date(period)
    return d[:7] if d else None


def avail_ts(rec: dict) -> str:
    return rec.get("release_ts") or rec.get("ingested_at") or ""


def prev_month(ym: str, delta: int) -> str:
    y, m = int(ym[:4]), int(ym[5:7])
    total = y * 12 + (m - 1) - delta
    ny, nm = divmod(total, 12)
    return f"{ny:04d}-{nm + 1:02d}"


def build_cpi_headline() -> dict[str, dict]:
    by_month: dict[str, dict] = {}
    for rec in load_batches("imf_cpi_vietnam"):
        val = safe_float(rec.get("value"))
        ym = norm_month(rec.get("observation_period"))
        if val is None or val <= 0 or not ym:
            continue
        ts = avail_ts(rec)
        cur = by_month.get(ym)
        if cur is None or ts >= cur["available_at"]:
            by_month[ym] = {"month": ym, "index": val, "available_at": ts}

    for ym, row in by_month.items():
        p1 = by_month.get(prev_month(ym, 1))
        p12 = by_month.get(prev_month(ym, 12))
        row["mom"] = round(100.0 * (row["index"] - p1["index"]) / p1["index"], 4) if p1 else None
        row["yoy"] = round(100.0 * (row["index"] - p12["index"]) / p12["index"], 4) if p12 else None
        row["index"] = round(row["index"], 4)
    return by_month


def build_cpi_components() -> list[dict]:
    by_key: dict[tuple[str, str], dict] = {}
    for rec in load_batches("imf_cpi_components_vietnam"):
        sid = rec.get("series_id", "")
        if sid not in COICOP_LABELS:
            continue
        val = safe_float(rec.get("value"))
        ym = norm_month(rec.get("observation_period"))
        if val is None or val <= 0 or not ym:
            continue
        ts = avail_ts(rec)
        cur = by_key.get((sid, ym))
        if cur is None or ts >= cur["available_at"]:
            by_key[(sid, ym)] = {"series_id": sid, "month": ym, "index": val, "available_at": ts}

    rows: list[dict] = []
    for (sid, ym), item in sorted(by_key.items(), key=lambda x: (x[0][1], x[0][0])):
        p1 = by_key.get((sid, prev_month(ym, 1)))
        p12 = by_key.get((sid, prev_month(ym, 12)))
        code, name_vi, name_en = COICOP_LABELS[sid]
        rows.append(
            {
                "seriesId": sid,
                "code": code,
                "nameVi": name_vi,
                "nameEn": name_en,
                "month": ym,
                "index": round(item["index"], 3),
                "mom": round(100.0 * (item["index"] - p1["index"]) / p1["index"], 3) if p1 else None,
                "yoy": round(100.0 * (item["index"] - p12["index"]) / p12["index"], 3) if p12 else None,
                "availableAt": item["available_at"],
            }
        )
    return rows


def build_daily_series(folder_name: str, key_fn=None) -> dict[tuple[str, str], dict]:
    by_key: dict[tuple[str, str], dict] = {}
    today_iso = date.today().isoformat()
    for rec in load_batches(folder_name):
        val = safe_float(rec.get("value"))
        d = norm_date(rec.get("observation_period"))
        if val is None or val <= 0 or not d or d > today_iso:
            continue
        k = key_fn(rec) if key_fn else folder_name
        if not k:
            continue
        ts = avail_ts(rec)
        cur = by_key.get((k, d))
        if cur is None or ts >= cur["available_at"]:
            by_key[(k, d)] = {"key": k, "date": d, "value": val, "available_at": ts}
    return by_key


def classify_fuel(rec: dict) -> str | None:
    payload = rec.get("raw_payload") or {}
    title = str(payload.get("title") or "").upper()
    if "E10" in title and "95" in title:
        return "E10_RON95"
    if "RON 95" in title or "RON95" in title:
        return "RON95"
    return None


def build_iip() -> list[dict]:
    by_month: dict[str, dict] = {}
    for rec in load_batches("nso_iip_vietnam"):
        val = safe_float(rec.get("value"))
        ym = norm_month(rec.get("observation_period"))
        if val is None or val <= 0 or not ym:
            continue
        ts = avail_ts(rec)
        cur = by_month.get(ym)
        if cur is None or ts >= cur["available_at"]:
            by_month[ym] = {"month": ym, "index": val, "available_at": ts}

    rows: list[dict] = []
    for ym in sorted(by_month):
        cur = by_month[ym]
        p12 = by_month.get(prev_month(ym, 12))
        yoy = round(100.0 * (cur["index"] - p12["index"]) / p12["index"], 3) if p12 else None
        rows.append(
            {
                "month": ym,
                "index": round(cur["index"], 2),
                "yoy": yoy,
                "availableAt": cur["available_at"],
            }
        )
    return rows


def agg_monthly(daily_map: dict[tuple[str, str], dict], target_key: str) -> dict[str, dict]:
    buckets: dict[str, list[tuple[float, str, str]]] = defaultdict(list)
    for (k, d), item in daily_map.items():
        if k != target_key:
            continue
        buckets[d[:7]].append((item["value"], d, item["available_at"]))

    out: dict[str, dict] = {}
    for ym, vals in buckets.items():
        nums = [v[0] for v in vals]
        out[ym] = {
            "avg": round(sum(nums) / len(nums), 2),
            "min": round(min(nums), 2),
            "max": round(max(nums), 2),
            "count": len(nums),
            "latestDate": max(v[1] for v in vals),
            "latestAvailableAt": max(v[2] for v in vals),
        }
    return out


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    cpi_map = build_cpi_headline()
    cpi_components = build_cpi_components()
    brent_daily = build_daily_series("brent_oil_daily", lambda _: "brent_oil")
    fx_daily = build_daily_series("usd_vnd_daily", lambda _: "usd_vnd")
    fuel_daily = build_daily_series("vn_fuel_e10_ron95", classify_fuel)
    iip_rows = build_iip()
    iip_map = {r["month"]: r for r in iip_rows}

    brent_m = agg_monthly(brent_daily, "brent_oil")
    fx_m = agg_monthly(fx_daily, "usd_vnd")
    ron95_m = agg_monthly(fuel_daily, "RON95")
    e10_m = agg_monthly(fuel_daily, "E10_RON95")

    all_months = sorted(set(cpi_map) | set(brent_m) | set(fx_m) | set(ron95_m) | set(e10_m))

    monthly_overview = []
    for ym in all_months:
        c = cpi_map.get(ym)
        b = brent_m.get(ym)
        f = fx_m.get(ym)
        r95 = ron95_m.get(ym)
        e10 = e10_m.get(ym)
        iip = iip_map.get(ym)
        monthly_overview.append(
            {
                "month": ym,
                "cpiIndex": c["index"] if c else None,
                "cpiMom": c["mom"] if c else None,
                "cpiYoy": c["yoy"] if c else None,
                "cpiAvailableAt": c["available_at"] if c else None,
                "brentAvg": b["avg"] if b else None,
                "brentMin": b["min"] if b else None,
                "brentMax": b["max"] if b else None,
                "brentCount": b["count"] if b else 0,
                "fxAvg": f["avg"] if f else None,
                "fxMin": f["min"] if f else None,
                "fxMax": f["max"] if f else None,
                "fxCount": f["count"] if f else 0,
                "ron95Avg": r95["avg"] if r95 else None,
                "ron95Count": r95["count"] if r95 else 0,
                "e10Avg": e10["avg"] if e10 else None,
                "e10Count": e10["count"] if e10 else 0,
                "iipIndex": iip["index"] if iip else None,
                "iipYoy": iip["yoy"] if iip else None,
            }
        )

    # Daily series since 2022-01-01 to keep bundle snappy while covering full fuel + multi-year history
    cutoff_daily = "2022-01-01"
    all_daily_dates = sorted(
        {
            d
            for m in (brent_daily, fx_daily, fuel_daily)
            for (_, d) in m
            if d >= cutoff_daily
        }
    )
    market_daily = []
    for d in all_daily_dates:
        b = brent_daily.get(("brent_oil", d))
        f = fx_daily.get(("usd_vnd", d))
        r95 = fuel_daily.get(("RON95", d))
        e10 = fuel_daily.get(("E10_RON95", d))
        market_daily.append(
            {
                "date": d,
                "brent": round(b["value"], 2) if b else None,
                "fx": round(f["value"], 2) if f else None,
                "ron95": round(r95["value"], 0) if r95 else None,
                "e10": round(e10["value"], 0) if e10 else None,
            }
        )

    # Nowcasting feature context (coverage & source ages per target month since 2022-01)
    latest_cpi_months = sorted(cpi_map)
    latest_iip_months = sorted(iip_map)
    nowcast_features = []
    for ym in [m for m in all_months if m >= "2022-01"]:
        prior_cpis = [m for m in latest_cpi_months if m < ym]
        lag_cpi_m = prior_cpis[-1] if prior_cpis else None
        prior_iips = [m for m in latest_iip_months if m < ym and iip_map[m]["yoy"] is not None]
        lag_iip_m = prior_iips[-1] if prior_iips else None

        has_cpi = lag_cpi_m is not None
        has_brent = ym in brent_m and brent_m[ym]["count"] > 0
        has_fx = ym in fx_m and fx_m[ym]["count"] > 0
        has_fuel = (ym in ron95_m and ron95_m[ym]["count"] > 0) or (ym in e10_m and e10_m[ym]["count"] > 0)
        has_iip = lag_iip_m is not None
        cov = round(100.0 * sum([has_cpi, has_brent, has_fx, has_fuel, has_iip]) / 5.0, 1)

        def month_diff(later: str, earlier: str) -> int:
            return (int(later[:4]) - int(earlier[:4])) * 12 + (int(later[5:7]) - int(earlier[5:7]))

        nowcast_features.append(
            {
                "targetMonth": ym,
                "coveragePct": cov,
                "cpiLagMonth": lag_cpi_m,
                "cpiAgeMonths": month_diff(ym, lag_cpi_m) if lag_cpi_m else None,
                "cpiMomLatest": cpi_map[lag_cpi_m]["mom"] if lag_cpi_m else None,
                "brentAvgMtd": brent_m[ym]["avg"] if has_brent else None,
                "brentCountMtd": brent_m[ym]["count"] if has_brent else 0,
                "fxAvgMtd": fx_m[ym]["avg"] if has_fx else None,
                "fxCountMtd": fx_m[ym]["count"] if has_fx else 0,
                "ron95AvgMtd": ron95_m[ym]["avg"] if ym in ron95_m else None,
                "e10AvgMtd": e10_m[ym]["avg"] if ym in e10_m else None,
                "fuelCountMtd": (ron95_m[ym]["count"] if ym in ron95_m else 0)
                + (e10_m[ym]["count"] if ym in e10_m else 0),
                "iipLagMonth": lag_iip_m,
                "iipAgeMonths": month_diff(ym, lag_iip_m) if lag_iip_m else None,
                "iipYoyLatest": iip_map[lag_iip_m]["yoy"] if lag_iip_m else None,
            }
        )

    # Current nowcast JSON
    current_nowcast = json.loads((FORECAST_OUT / "midas_current_nowcast.json").read_text(encoding="utf-8"))

    # Backtest metrics CSV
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

    # Backtest predictions CSV (last 48 months for clear charting + full summary)
    backtest_predictions = []
    with open(FORECAST_OUT / "midas_backtest_predictions.csv", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            tm = row["target_month"][:7]
            actual = safe_float(row.get("actual_cpi_mom_percent"))
            full_ms = safe_float(row.get("full_multisource_ridge"))
            ar_midas = safe_float(row.get("ar_midas_ridge"))
            cpi_only = safe_float(row.get("cpi_only_ridge"))
            naive = safe_float(row.get("naive_last_cpi"))
            lo90 = safe_float(row.get("full_multisource_ridge_interval_lower_90"))
            hi90 = safe_float(row.get("full_multisource_ridge_interval_upper_90"))
            if actual is None:
                continue
            backtest_predictions.append(
                {
                    "month": tm,
                    "actual": round(actual, 4),
                    "fullMultisource": round(full_ms, 4) if full_ms is not None else None,
                    "arMidas": round(ar_midas, 4) if ar_midas is not None else None,
                    "cpiOnly": round(cpi_only, 4) if cpi_only is not None else None,
                    "naive": round(naive, 4) if naive is not None else None,
                    "lower90": round(lo90, 4) if lo90 is not None else None,
                    "upper90": round(hi90, 4) if hi90 is not None else None,
                }
            )

    # Pipeline health JSON
    pipeline_metrics = json.loads((AUDIT_REPORTS / "pipeline_metrics_latest.json").read_text(encoding="utf-8"))

    # Write outputs
    (OUT_DIR / "monthlyOverview.json").write_text(
        json.dumps(monthly_overview, ensure_ascii=False), encoding="utf-8"
    )
    # Keep CPI components from 2020-01 onward for sleek size (still 6+ years x 12 groups = ~970 rows)
    cpi_components_trimmed = [r for r in cpi_components if r["month"] >= "2020-01"]
    (OUT_DIR / "cpiComponents.json").write_text(
        json.dumps(cpi_components_trimmed, ensure_ascii=False), encoding="utf-8"
    )
    (OUT_DIR / "marketDaily.json").write_text(
        json.dumps(market_daily, ensure_ascii=False), encoding="utf-8"
    )
    (OUT_DIR / "iipMonthly.json").write_text(
        json.dumps(iip_rows, ensure_ascii=False), encoding="utf-8"
    )
    (OUT_DIR / "nowcastBundle.json").write_text(
        json.dumps(
            {
                "generatedAt": datetime.utcnow().isoformat() + "Z",
                "currentNowcast": current_nowcast,
                "nowcastFeatures": nowcast_features,
                "backtestMetrics": backtest_metrics,
                "backtestPredictions": backtest_predictions,
                "pipelineMetrics": pipeline_metrics,
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print(
        f"Exported: monthlyOverview={len(monthly_overview)}, "
        f"cpiComponents={len(cpi_components_trimmed)}, "
        f"marketDaily={len(market_daily)}, "
        f"iipMonthly={len(iip_rows)}, "
        f"backtestPredictions={len(backtest_predictions)}"
    )


if __name__ == "__main__":
    main()
