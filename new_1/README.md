# Workflow Optimization Framework: POC v1 runbook

Scans Databricks workflows for cost, reliability and compute-efficiency issues using **system tables only**.
It **creates no catalogs, schemas or tables**. It creates one AI/BI dashboard and one Genie space.

## Files (import all three into the same workspace folder)

| File | Purpose | Creates |
|---|---|---|
| `01_workflow_scanner.py` | Runs the scan, shows task summary and findings | Temp views only |
| `02_deploy_dashboard.py` | Builds and publishes the AI/BI dashboard | 1 dashboard |
| `03_deploy_genie_space.py` | Builds the Genie space (instructions, sample questions, example SQL) | 1 Genie space |

Notebooks 02 and 03 run `%run ./01_workflow_scanner` to reuse its queries, so keep 01 in the same folder.

## Prerequisites

- Unity Catalog compute, DBR 15.4 or later, with `SELECT` on `system.lakeflow`, `system.compute` and `system.billing`.
- A running SQL warehouse ID (Pro or serverless) for the dashboard and Genie space.
- Permission to create dashboards and Genie spaces.
- Python SDK `databricks-sdk` (included in current DBR).

## Parameters (widgets, defined in 01 and shared)

| Widget | Default | Meaning |
|---|---|---|
| `name_filter` | `ptacts` | Jobs whose name or tags contain this text |
| `lookback_days` | `30` | History window |
| `price_markup` | `1.093` | Contract markup on DBU list price |
| `fail_rate` | `0.2` | Failure-rate threshold for findings |
| `low_cpu_pct` | `15` | Low worker CPU threshold |
| `min_dbr_major` | `15` | Flag runtimes older than this major version |
| `required_tags` | `Component,SubGroup,ComponentID` | Cluster tags that must exist |
| `export_dir` | blank | Folder for the `.lvdash.json` export in 02 (blank = your workspace home) |
| `ai_endpoint` | blank | Optional model endpoint for AI explanations (blank = skip) |
| `warehouse_id` | blank | SQL warehouse for 02 and 03 |
| `deploy` | `no` | Set to `yes` in 02 or 03 to create the object |
| `parent_path` | blank | Optional existing workspace folder for the new objects |

## Run order

1. **Run 01 top to bottom.** Check that it prints the jobs in scope and shows task and findings tables. Fix any column errors first.
2. **Run 02 with `deploy = no`**, confirm it prints "5 datasets, 8 widgets". Then set `warehouse_id`, set `deploy = yes`, and run again. It prints the dashboard link.
3. **Run 03 the same way.** It prints "8 tables, 4 example queries", then the Genie link after deploy.

02 also writes `workflow_optimization_poc.lvdash.json` to `export_dir`. Import it in the UI, or commit it to GitLab and deploy it as a bundle dashboard (the notebook prints the YAML snippet).

Each deploy adds a timestamp to the object name, so re-runs do not collide. Delete old copies manually.

## Instructions for Genie (copy into the chat)

> Open the folder containing `README.md` and the notebooks `01_workflow_scanner`, `02_deploy_dashboard` and `03_deploy_genie_space`. Run 01 with the default widgets and summarize the total cost, failed runs and the findings by rule. Then run 02 and 03 with `deploy = no` and confirm the counts printed. Stop and ask me before setting `deploy = yes`.

If Genie cannot run notebooks, run them manually in the order above.

## Further steps

See `NEXT_STEPS.md` for the remaining steps, which of them Genie can run, and prompts to paste.

## What the scan checks (rules)

`HIGH_FAILURE_RATE`, `LOW_CPU_HIGH_AUTOSCALE`, `SPOT_CHURN`, `COST_CONCENTRATION`, `DBR_DRIFT`, `MISSING_CLUSTER_TAGS`, `RUNTIME_VARIANCE`.
Rules detect issues. The optional AI step only explains them from the evidence text.

## Known limits

- Cost is DBU list price times the markup. It excludes AWS infrastructure cost.
- Task cost is the job-run cost split by task duration. Tasks sharing a cluster overlap in time, so CPU numbers describe the cluster during the task window.
- Not yet covered: table health (`DESCRIBE DETAIL/HISTORY`), skew from Spark event logs, code scan from Git, and paused-job status (needs the Jobs API).
- No tables are created, so findings are not saved and there is no trend history.
- `system.query.history` is not used, because job-cluster tasks have no rows there.
- The dashboard is published without embedded credentials. Viewers need read access to the system tables.

## Troubleshooting

- **Column not found:** system table schemas differ by workspace. Send the error text and the table name.
- **Dashboard creation rejected:** copy the printed error. The widget JSON follows the standard export shape and may need a small fix.
- **Genie space rejected:** the error names the table or field. Remove that table from `TABLES` in 03 and re-run.
- **`%run` fails:** make sure all three notebooks are in the same folder.
- **Empty results:** widen `lookback_days` or change `name_filter`.
