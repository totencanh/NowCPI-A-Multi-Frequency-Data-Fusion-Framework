# NowCPI event and lakehouse model

## Ingestion event

Each collector wraps one source observation in a common event envelope:

| Field | Purpose |
|---|---|
| `schema_version` | Envelope version |
| `event_id` | Stable SHA-256 identity from source and source record ID |
| `source`, `series_id`, `country` | Source and economic series identifiers |
| `observation_period`, `frequency` | Period represented by the observation |
| `value`, `unit` | Measured value and unit |
| `release_ts`, `ingested_at` | Publication time when known and collection time |
| `source_record_id` | Source-level observation identity |
| `raw_payload` | Original source row/object retained for traceability |

## Medallion layers

- **Raw files:** The initial JSON files remain in `data/raw/`; each subsequent
  run writes a timestamped batch containing only new or revised events under
  `data/raw/<source-file-stem>/`.
- **Bronze:** The Kafka stream consumer stores the original `event_json`, parsed
  common envelope fields, `raw_payload_json`, Kafka topic/partition/offset, and
  `bronze_ingested_at` in `bronze.kafka_events` at
  `s3a://<MINIO_BUCKET>/bronze/kafka_events`. Silver preserves source, event,
  Kafka offset, release, ingestion, and derived `available_at` metadata;
  invalid/out-of-scope records are written to matching `silver.*_rejected`
  Delta tables instead of being imputed. It merges observations by the stable
  series/country/date/unit business key.
- **Batch backfills:** `processing/spark/bronze/cpi.py` and `market.py` remain
  available to load JSON directly into source-specific Bronze Delta tables.
- **Silver:** Spark validates the event contract, normalizes observation dates,
  frequencies, values, units, and fuel product identity, and retains event,
  source, Kafka lineage, release time, ingestion time, and `available_at` next
  to the standardized measurement. Missing or invalid values are not imputed;
  invalid and out-of-scope events are persisted in topic-specific
  `silver.*_rejected` tables. All valid historical observations are retained;
  future-dated observations and invalid records are rejected. PPI is excluded;
  monthly NSO IIP index is retained. Legacy annual World Bank growth events
  are rejected. Silver does not pivot or aggregate indicators.
- **Gold:** dbt publishes subject-specific analytical tables, monthly CPI
  labels, and a separate nowcasting feature table. The feature table uses
  target-month market-to-date observations and applies an `available_at`
  cutoff to market data and lagged CPI/IIP inputs. CPI labels are kept out of
  model features. NSO IIP stays monthly, with year-over-year growth derived by
  comparing the same month across years. Additional Power BI models expose a monthly multi-source
  overview, long-form monthly CPI components with exact prior-month/prior-year
  comparisons, and long-form daily market values. These reporting models do not
  imply that all sources are predictors in the current forecast.

The current forecasting script reads point-in-time Gold features and monthly
CPI labels through Trino. Full multi-source Ridge is the primary production
model; eligible inputs include lagged CPI, weekly Brent returns and monthly
Brent, USD/VND, domestic fuel, monthly NSO IIP growth, and source-missingness
indicators. AR-MIDAS, CPI-only, naive, and other estimators are comparisons or
fallbacks. CPI components are retained for analysis and dashboards. Historical
source vintages are incomplete, so the current model policy does not prove
that each macro source improves historical forecast accuracy. Check the
`nowcast_model` field in the result to identify the estimator used for a run.

Do not combine observations at different frequencies before a temporal
alignment policy is defined. Monthly NSO IIP is represented as an index, with
YoY growth derived only when the same month from the previous year is present.
