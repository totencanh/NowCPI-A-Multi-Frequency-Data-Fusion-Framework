# Seminar scope and research framing

## Recommended title

**NowCPI: A Multi-Frequency Data Fusion Framework for Real-Time Inflation
Nowcasting in Vietnam via Streaming Lakehouse Architecture under Asynchronous
Multi-Source Data**

Vietnamese working title:

**NowCPI: Khung hợp nhất dữ liệu đa tần suất cho dự báo nhanh lạm phát tại Việt
Nam qua kiến trúc Streaming Lakehouse với nhiều nguồn dữ liệu đến bất đồng bộ**

This title keeps the lakehouse and asynchronous-data contribution while naming
the actual forecasting target and predictor block. “Real-time” is avoided as a
claim of continuous predictions: ingestion to Bronze streams continuously, but
source collection and the nowcast are scheduled daily.

## Research objective

Develop and evaluate a multi-frequency, point-in-time feature pipeline for
estimating Vietnam's monthly headline CPI month-over-month inflation for the
month after the latest actual CPI observation. Full multi-source Ridge is the
primary model and combines the latest eligible CPI lag with high-frequency
market inputs (Brent, USD/VND, and domestic fuel), monthly NSO IIP, and
missingness indicators. The workflow runs daily, while Kafka-to-Bronze streams
continuously. The target may be a delayed historical month when source
publication data arrive late.

## Current model and data roles

| Data | Frequency | Role in the current work |
|---|---|---|
| Vietnam headline CPI | Monthly | Target label/training outcome; latest eligible CPI MoM lag is an input to the primary model and comparison models |
| Brent price | Daily source, converted to weekly log returns | High-frequency predictors in the multi-source model; also used by AR-MIDAS comparison |
| USD/VND and domestic fuel prices | Daily | Multi-source model features when eligible at the point-in-time cutoff; also Gold/Power BI analysis |
| CPI components | Monthly | Gold/Power BI analysis; not currently a primary-model feature |
| Vietnam NSO industrial production index | Monthly | Multi-source model feature when eligible; YoY growth is derived from the index |
| News | Not collected | NLP/news features are outside the implemented seminar scope |

The primary model is **Full multi-source Ridge**. AR-MIDAS, CPI-only, naive,
AR(1), U-MIDAS, and alternative estimators are comparison models or fallbacks.
The primary-model policy does not mean every source has enough historical
point-in-time coverage to demonstrate incremental predictive value; report
that limitation alongside model results.

## Asynchronous availability and forecast timing

The nowcast freezes a UTC information cutoff at the beginning of a run. Brent
observations are included only when their `available_at` is no later than that
cutoff. CPI labels and the optional lagged CPI input are checked independently
against `label_available_at`. A source that arrives late is not imputed or
silently synchronized; it becomes eligible in a later run. The output records
the cutoff and the model processing start, end, and duration separately.

`available_at` is the pipeline's best recorded availability time, preferring a
source release timestamp and falling back to transport/ingestion timestamps.
It is not guaranteed to be the original public-release time for every source.

## Evaluation and claims

- Treat Full multi-source Ridge as the primary configuration. Compare it on
  common eligible origins with naive last-CPI, AR(1), CPI-only Ridge, AR-MIDAS,
  and alternative estimators using MAE/RMSE and paired analysis when sample
  size permits.
- Historical source-release vintages are not archived. Historical metrics are
  pseudo-out-of-sample diagnostics using available history, not proof of
  vintage-accurate real-time performance.
- Keep strict historical PIT results separate from pseudo-vintage diagnostics
  that use assumed availability dates. Current historical archives do not
  provide macro-source vintages for old forecast cutoffs, so sourcewise
  incremental lift remains unproven; prospective snapshots can build evidence
  only for future origins.
- Treat the forecast as an estimate for the target month, not an official CPI
  release. State the target month and data cutoff beside every reported value.
- Do not call CPI component MoM/YoY values “contributions” to headline CPI
  unless CPI expenditure weights and a contribution calculation are added.

## Seminar story

1. Explain asynchronous ingestion and the Raw/Bronze/Silver/Gold lakehouse.
2. Show that observations keep frequency and availability context.
3. Explain multi-frequency feature construction: retain source grains, form
   weekly/monthly market features, and filter every input by its availability
   at the forecast cutoff.
4. Present Full multi-source Ridge as the primary model and compare it with
   naive, AR(1), CPI-only, and AR-MIDAS baselines; state clearly that current
   historical vintage gaps prevent a strict claim of incremental source lift.
5. Use CPI components and other Gold marts in Power BI for complementary
   economic monitoring, distinguishing predictors from reporting-only data.
