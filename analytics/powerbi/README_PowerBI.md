# NowCPI — Power BI Dashboard

Interactive Power BI report for **NowCPI: A Multi-Frequency Data Fusion Framework for Real-Time Inflation Nowcasting in Vietnam via Streaming Lakehouse Architecture under Asynchronous Multi-Source Data**.

The report visualizes Vietnam's headline CPI, CPI components, market inputs, industrial production, and the current monthly CPI MoM nowcast. It is a reporting client for the NowCPI lakehouse, not a separate forecasting engine or continuously updated live dashboard.

## 1. Files and prerequisites

Recommended location in the existing repository:

```text
analytics/powerbi/
├── README.md                # Existing Trino connection guide (keep)
├── README_PowerBI.md        # This dashboard guide
└── PowerBI_seminar.pbix     # Power BI report (approximately 2.6 MiB)
```

- Windows with a current version of [Power BI Desktop](https://powerbi.microsoft.com/desktop/). The inspected report metadata indicates the November 2026 release; use a compatible version or newer if an older installation cannot open the file.
- For refreshing only: Docker Desktop with Docker Compose, the NowCPI repository and its configured local lakehouse, and the community Trino Power BI connector (`Trino.mez`).
- Deneb is used for the prediction interval on page 5. The custom visual is included in the supplied report package; if blocked, check your Power BI custom visual settings or install Deneb from AppSource as permitted by your organization.
- Git and write access to the project's GitHub repository are required only for publishing changes.

## 2. Open the saved report (quick demo)

1. Download or clone the existing NowCPI repository, then locate `analytics/powerbi/PowerBI_seminar.pbix`. If downloading through GitHub, use the raw file/download option rather than saving the GitHub HTML page.
2. Open Power BI Desktop and select **File → Open report → Browse**, then choose the PBIX file.
3. Navigate through the five pages using the navigation bar. Use the saved report's data for a demonstration if all visuals load correctly without connecting to the sources.
4. Do not click **Refresh** unless the original data sources are available or have been reconfigured for your machine. Imported snapshots can be viewed without starting Docker, Airflow or Trino; live/direct-query visuals, if any, require their source. Confirm storage mode in Model view rather than assuming it.

The PBIX is not an executable and does not itself run Airflow, dbt or the nowcasting model. GitHub stores the file; it does not render or execute the interactive Power BI report.

## 3. Report pages

| Page | Main visuals and purpose | Interaction |
|---|---|---|
| Inflation Overview | Headline CPI MoM/YoY/index KPI cards; MoM columns, YoY line and CPI index area | Observation-period slicer controls historical charts; latest-observation cards should remain fixed |
| CPI Components | Highest MoM/YoY, component availability, component bar charts, monthly heatmap, MoM vs. YoY scatter | Select one comparison month and optionally components; historical heatmap remains independent |
| Market Inputs | Monthly market KPIs, Brent area, USD/VND line, combined RON95/E10 line, monthly summary table | Monthly slicer controls monthly KPIs/table; daily slicer controls time-series charts independently |
| Industrial Production | Latest IIP KPIs, IIP index line, YoY growth columns, monthly detail table | No slicer; chart selections may filter detail table while latest KPIs remain fixed |
| Nowcast Context | Predicted CPI MoM, target/actual months, coverage, training rows, model/cutoff, Deneb nominal 90% interval, historical context coverage and current feature context | Current forecast and historical context should not cross-filter one another |

## 4. Data sources

The project exposes the following Gold tables through Trino (`delta.gold`). Power BI display names in the supplied PBIX include the prefix `gold gold_`.

| Trino table | Grain | Report usage |
|---|---|---|
| `gold_powerbi_monthly_overview` | Country-month | CPI headline and monthly market KPI values |
| `gold_powerbi_cpi_components` | Country-component-month | CPI component analysis |
| `gold_powerbi_market_daily` | Country-indicator-day | Brent, exchange rate, domestic fuel and daily observation counts |
| `gold_iip_monthly` | Country-month | Industrial production index and YoY growth |
| `gold_nowcasting_features` | Country-target month | Feature context, observation age and coverage |

The sixth report table, `midas_current_nowcast`, corresponds to the separate local forecasting output:

```text
forecasting/outputs/midas_current_nowcast.json
```

Despite its historical filename, the primary estimate is produced by the full multi-source Ridge model when that model is selected by the pipeline. AR-MIDAS is a comparison model. Read the model name and cutoff from the actual output instead of assuming a fixed value.

## 5. Refresh using the local NowCPI pipeline

### 5.1 Start the backend

From the root of the existing, configured NowCPI repository, in PowerShell:

```powershell
docker compose --profile airflow up -d --build
docker compose ps
```

Follow the repository's main [README](../../README.md) and [Airflow guide](../../infra/airflow/README.md) for any environment configuration or initial setup. A fresh clone does not necessarily contain a populated lakehouse; local data/runtime files are excluded by the repository's `.gitignore`.

Open Airflow at `http://localhost:8085`. Trigger `nowcpi_daily_pipeline` manually if a fresh run is required. Wait until the relevant source ingestion, Bronze/Silver processing, dbt Gold and current nowcast tasks have succeeded. Verify the latest run and output timestamps. Avoid duplicate runs. The `nowcpi_full_history_rebuild` DAG is for intentional historical rebuilds or Silver migrations, not routine report refreshes.

Confirm Trino is accessible at `http://localhost:8080` and that the five Gold tables exist. For an already populated lakehouse, starting the required services and refreshing the report may be sufficient; rebuilding all historical data is not normally necessary.

### 5.2 Install the Trino connector (one-time setup)

Use the existing [Power BI connector guide](README.md) for the local open-source Trino deployment.

1. Download the prebuilt `Trino.mez` from the link in the [PowerBITrinoConnector README](https://github.com/CreativeDataEU/PowerBITrinoConnector/blob/master/README.md). A repository source ZIP is not the same as a built connector.
2. Place it in `%USERPROFILE%\Documents\Power BI Desktop\Custom Connectors` (or the redirected Documents folder if using OneDrive).
3. In Power BI Desktop, open **File → Options and settings → Options → Security → Data Extensions** and allow the connector if you trust it and your organization permits it. The connector is community-maintained and not Microsoft-certified. Do not relax organizational security requirements.
4. Restart Power BI Desktop.

Local connection parameters documented by the repository:

| Parameter | Value |
|---|---|
| Host | `localhost` |
| Port | `8080` |
| Catalog | `delta` |
| User | `nowcpi` |
| SQL Query | Leave blank when browsing tables |
| Authentication | Anonymous for the documented local configuration |

### 5.3 Reconnect the existing PBIX queries

Open **Home → Transform data → Data source settings**. Inspect the existing Power Query source steps and permissions. For the Gold queries, update the Trino connection if necessary using the documented settings; use the actual server/authentication if the deployment differs. Select `delta → gold` in Navigator if reconnecting a query.

For the `midas_current_nowcast` query, inspect the Source step and replace the old local JSON path with the absolute path to `forecasting/outputs/midas_current_nowcast.json` in your own clone. Preserve the existing transformation steps, column names and data types so that DAX and visuals remain bound correctly. A fresh pipeline run is necessary to produce a fresh JSON output; refreshing the PBIX alone does not generate a forecast.

Click **Close & Apply**, then **Home → Refresh**. Review refresh errors rather than re-importing duplicate tables. Check the latest actual CPI month, target month, data cutoff and coverage after refresh. The saved slicer ranges may need to be expanded when new dates arrive.

## 6. Data interpretation and validation

- CPI and IIP are index levels or growth rates, not additive quantities. Use actual monthly dates and correctly scoped measures, not the sum of monthly indices or monthly YoY rates. Likewise, market prices/rates should not be summed across observations. Average is appropriate when there is one valid row per country/indicator/period or the desired statistic is explicitly an average.
- Keep the comparison-month slicer at a single month. For the CPI heatmap, use actual month-year columns and an independent historical range. The scatter tooltip should not sum the component index.
- For the monthly market summary, the monthly selector must filter both average and observation count. Where the selector comes from a separate monthly overview table, use the existing correct relationship or an explicit month mapping (`TREATAS`). Check that distinct observed days do not exceed the number of days in the selected month. Missing fuel or market observations remain null; do not substitute zero.
- Growth fields with names ending in `_percent` may already contain percentage-point numbers (e.g., 5.08 for 5.08%). Check the actual field/measure scale before applying Power BI Percentage format; divide by 100 only when converting such numbers to fractional values for that format.
- The prediction target is the month immediately following the latest actual CPI month, not automatically the current calendar month. The forecast cutoff is an information cutoff, not the target month. The nominal interval is model uncertainty, not a guaranteed realized coverage rate.
- Historical feature-context coverage is distinct from training feature coverage and forecast accuracy. The historical source vintages are incomplete; historical context is not a vintage-accurate real-time backtest. A stored zero coverage must not be interpreted as verified historical source absence without checking the source logic.
- Keep the current context table filtered to the forecast target, using the `Is Current Nowcast Month = 1` visual-level filter, and include the actual target date as a grouping field. Check that it contains one country-target-month row for Vietnam and that its values are not presented as exact point-in-time model inputs unless verified.

### Release checklist

The supplied PBIX was inspected structurally, but its DAX execution and rendered results were not tested in Power BI Desktop. Before publishing the corrected report:

- [ ] Page 1: check monthly granularity, index aggregation and latest KPI isolation.
- [ ] Page 2: use month-year Heatmap columns, limit the historical window, correct scatter tooltip aggregation and test coverage card filtering.
- [ ] Page 3: remove Sum aggregation from USD/VND and fuel charts; use actual daily dates and verify both fuel series, monthly table and unit labels.
- [ ] Page 4: remove Sum aggregation from IIP index, YoY chart and detail table; use actual monthly dates and verify diverging colors around zero.
- [ ] Page 5: verify historical coverage uses the intended monthly granularity/range, the current feature table is correctly scoped, and Deneb interval bounds match the output.
- [ ] Test each slicer, chart interaction, navigation tab and the latest values after refresh. Save and reopen the final PBIX.

## 7. Commit and push to GitHub

Use the team's existing local clone. Do not initialize a new repository inside it or overwrite the original `analytics/powerbi/README.md`. Copy the final PBIX and this README to `analytics/powerbi/`. The example below assumes the files are already there.

From the repository root:

```powershell
git status
git remote -v
git branch --show-current
```

Make sure the remote and current branch are the intended ones. Commit or otherwise safely set aside unrelated changes before updating your branch. If your branch tracks a remote, update it with the team's agreed workflow (for example `git pull --ff-only` when the working tree is clean). Do not force-push.

Create a dedicated feature branch if the team uses pull requests:

```powershell
git switch -c feature/powerbi-dashboard
```

Stage only the two report files:

```powershell
git add -- analytics/powerbi/PowerBI_seminar.pbix analytics/powerbi/README_PowerBI.md
git diff --cached --stat
git status
git commit -m "Add NowCPI Power BI dashboard and user guide"
git push -u origin HEAD
```

Open a pull request from the new branch to the team's target branch (often `main`) if required. If the team already assigned you a branch, skip branch creation and push that branch instead. If the remote rejects the push, resolve the branch divergence or permission issue with the team; do not use `--force` as a shortcut.

The inspected PBIX is approximately 2.6 MiB, so Git LFS is not needed for this version. If the file grows, follow the repository's binary-file policy. PBIX is a binary artifact and is not conveniently diffable; do not commit multiple duplicate PBIX versions unnecessarily. A Power BI Project (PBIP) may be considered later for source-control-friendly collaboration.

**Before publishing:** verify that the PBIX's imported data, embedded source paths, connection information and custom visuals are permitted for the repository's audience. Never commit `.env` files, passwords, access tokens, private source payloads or runtime volumes. Do not use `git add .` indiscriminately. GitHub access does not replace Power BI sharing or licensing requirements.

## 8. Troubleshooting

| Issue | Check |
|---|---|
| Report cannot open | Install a compatible or newer Power BI Desktop version; ensure the downloaded file is the actual PBIX |
| Trino does not appear | Verify `.mez` location, trusted custom connector settings and restart Desktop |
| Trino connection refused | Check Docker, Trino and supporting services; ensure port 8080 is reachable |
| Gold tables are missing | Check the relevant Airflow/dbt Gold tasks and initial data availability |
| JSON source not found | Update the Source path to the current clone and confirm the nowcast task produced its output |
| Monthly summary never changes | Check Edit interactions and month propagation into both measures |
| Only one point or yearly totals | Use the actual date/month column instead of the Year-only hierarchy; review aggregation |
| Missing E10 values | Check observation availability and date range; do not fill historical gaps with zero |
| Deneb visual blocked | Check organizational custom visual policy and the installed/embedded Deneb visual |

For a saved-data demonstration, close Power BI Desktop when finished. For a local refresh session, stop the backend only after required tasks have finished or have been safely stopped. From the project root, `docker compose --profile airflow stop` stops the services without deleting stored volumes. Avoid `down -v` unless intentional data deletion is required.
