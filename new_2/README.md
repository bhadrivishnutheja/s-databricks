# Workflow Optimization Framework: POC v1 runbook

Scans Databricks workflows for cost, reliability and compute-efficiency issues using **system tables only**.
It **creates no catalogs, schemas or tables**. It creates one AI/BI dashboard and one Genie space.

## Files (import all of them into the same workspace folder)

| File | Purpose | Creates |
|---|---|---|
| `01_workflow_scanner.py` | Runs the scan, shows task summary and findings | Temp views only |
| `02_deploy_dashboard.py` | Builds and publishes the AI/BI dashboard | 1 dashboard |
| `03_deploy_genie_space.py` | Builds the Genie space (instructions, sample questions, example SQL) | 1 Genie space |
| `04_table_health.py` | Table health checks: optimized, compacted, vacuumed, change data feed, clustering, full reloads | 1 JSON file in a Volume folder, no tables |
| `05_skew_shuffle.py` | Data skew and disk spill from Spark event logs (needs log delivery) | 1 JSON file in a Volume folder, no tables |

Notebooks 02 and 03 run `%run ./01_workflow_scanner` to reuse its queries, so keep 01 in the same folder.

## Prerequisites

- Unity Catalog compute, DBR 15.4 or later, with `SELECT` on `system.lakeflow`, `system.compute` and `system.billing`.
- A running SQL warehouse ID (Pro or serverless) for the dashboard and Genie space.
- Permission to create dashboards and Genie spaces.
- Python SDK `databricks-sdk` (included in current DBR).

## Parameters (widgets, defined in 01 and shared)

| Widget | Default | Meaning |
|---|---|---|
| `workspace_scope` | `current` | `current`, `list` or `all` workspaces visible in system tables |
| `workspace_ids` | blank | Comma-separated workspace IDs when scope is `list` |
| `name_filter` | `ptacts` | DPL or job selector: job name or tag contains this text (blank = all jobs) |
| `repo_filter` | blank | Keep only jobs whose Git repo URL contains this text (uses the Jobs API, current workspace only) |
| `cluster_tag_filter` | blank | Keep only tasks whose cluster has this tag, as `key=value` (for example `SubComponent=IDH-PTACTS`) |
| `lookback_days` | `30` | History window |
| `price_markup` | `1.093` | Contract markup on DBU list price |
| `fail_rate` | `0.2` | Failure-rate threshold for findings |
| `low_cpu_pct` | `15` | Low worker CPU threshold |
| `min_dbr_major` | `15` | Flag runtimes older than this major version |
| `required_tags` | `Component,SubGroup,ComponentID` | Cluster tags that must exist |
| `export_dir` | blank | Folder for the `.lvdash.json` export in 02 (blank = your workspace home) |
| `extra_findings_path` | blank | Volume folder where notebooks 04 and later write findings as JSON lines. Notebook 01 reads every `.json` file there, so all checks appear in one findings list |
| `ai_endpoint` | blank | Optional model endpoint for AI explanations (blank = skip) |
| `report_file` | blank | Optional path to save the job-card report as an HTML file to share, e.g. `/Volumes/<cat>/<schema>/<vol>/workflow_report.html` |
| `warehouse_id` | blank | SQL warehouse for 02 and 03 |
| `deploy` | `no` | Set to `yes` in 02 or 03 to create the object |
| `parent_path` | blank | Optional existing workspace folder for the new objects |

## Scope: one DPL now, everything later

- **POC:** `workspace_scope = current` and one DPL, chosen with `name_filter` and optionally `repo_filter` or `cluster_tag_filter`.
- **Everything:** `workspace_scope = all`, and clear `name_filter`, `repo_filter` and `cluster_tag_filter`. Expect a longer run and a larger cost bill for the queries.
- The Scope cell in 01 shows which workspaces and jobs matched, and the repo and branch of each job when `repo_filter` is set.

## How to read the report (for engineers)

**Start with section 1 of notebook 01: the report.** It looks like this:

- **Four numbers on top:** estimated cost, the top job's share of it, failed task runs, and jobs to fix now.
- **One card per job, most expensive first.** Each card shows the cost, the runs, the failed task runs, the **cost per successful run**, and coloured issue tags: red = High, amber = Medium, grey = Low.
- **Tap a card to open its fix card**, which has four parts:
  - **Evidence:** the task or table, and what we saw.
  - **Suggested fix**
  - **Owner:** the identity the job runs as.
  - **How you will know it worked:** what the next scan should show.

Set `report_file` to save the same report as an HTML file you can send to the team. It opens in any browser.

Sections 2 to 4 are the same data as tables, to sort or download. The dashboard (02) shows these tables too, because AI/BI dashboards cannot show cards that open.

**Cost** is DBU list price (the effective list price when your account has one) times the contract markup. It is what the job cost, **not** the saving, and it excludes cloud VM cost. Usage rows with no price are counted and named in the report instead of being dropped silently.

Issue names, and the "how you will know it worked" text, come from the `RULES` list in 01. Engineers never see rule ids.

## How every check reaches the same dashboard

Every check, in 01 or in 04 and later, produces findings with the same eight columns:
`workspace_id, job_name, task_key, rule_id, severity, cost_usd, evidence, recommendation`.
Notebook 01 unions them into one `findings` view. The `issues` and `job_summary` views turn it into the plain report above, which feeds the notebook output, the dashboard and the Genie answers, so engineers see all checks in one place.
Notebooks 04 and later write one JSON-lines file each into `extra_findings_path`, a Volume folder, so no table is needed. Table-level findings use `task_key = "table: <name>"` and attach to the jobs that write the table.

To add a check later, write a notebook that outputs those columns to the same folder. No change to 01, 02 or 03 is needed.
The SQL warehouse behind the dashboard and Genie space needs read access to that Volume.

## Run order

1. **Run 01 top to bottom.** (If you also want table health: run 04 next with `extra_findings_path` set, then run 01 again with the same path.) Check that it prints the jobs in scope and shows task and findings tables. Fix any column errors first.
2. **Run 02 with `deploy = no`**, confirm it prints "6 datasets, 9 widgets". Then set `warehouse_id`, set `deploy = yes`, and run again. It prints the dashboard link.
3. **Run 03 the same way.** It prints "8 tables, 6 example queries", then the Genie link after deploy.

02 also writes `workflow_optimization_poc.lvdash.json` to `export_dir`. Import it in the UI, or commit it to GitLab and deploy it as a bundle dashboard (the notebook prints the YAML snippet).

Each deploy adds a timestamp to the object name, so re-runs do not collide. Delete old copies manually.

## Instructions for Genie (copy into the chat)

> Open the folder containing `README.md` and the notebooks `01_workflow_scanner`, `02_deploy_dashboard` and `03_deploy_genie_space`. Run 01 with the default widgets and summarize the total cost, failed runs and the findings by rule. Then run 02 and 03 with `deploy = no` and confirm the counts printed. Stop and ask me before setting `deploy = yes`.

If Genie cannot run notebooks, run them manually in the order above.

## Further steps

See `NEXT_STEPS.md` for the remaining steps, which of them Genie can run, and prompts to paste.

## What the scan checks (rules)

| Area | Issue shown to engineers | Rule id |
|---|---|---|
| Reliability | Fails often | `HIGH_FAILURE_RATE` |
| Reliability | Run time jumps around | `RUNTIME_VARIANCE` |
| Reliability | Retries (work paid for twice) | `RETRIES` |
| Cost | Runs on an all-purpose cluster (its cost is not tied to the job) | `ALL_PURPOSE_CLUSTER` |
| Compute | Workers mostly idle (cluster too big) | `LOW_CPU_HIGH_AUTOSCALE` |
| Compute | Spot nodes keep getting replaced | `SPOT_CHURN` |
| Compute | Old Databricks runtime | `DBR_DRIFT` |
| Cost | Biggest share of the cost | `COST_CONCENTRATION` |
| Cost | Missing cost tags | `MISSING_CLUSTER_TAGS` |
| Tables (04) | Too many small files, not optimized, not vacuumed, no clustering, full reload, change data feed off, auto-compaction off | `SMALL_FILES` and others |
| Spark (05) | Data skew, spills to disk | `DATA_SKEW`, `DISK_SPILL` |

Rules detect issues. The optional AI step only explains them from the evidence text.

## Known limits

- Cost is DBU list price times the markup. It excludes AWS infrastructure cost.
- Task cost is the job-run cost split by task duration. Tasks sharing a cluster overlap in time, so CPU numbers describe the cluster during the task window.
- Not yet covered: code scan from Git, and paused-job status (needs the Jobs API). Table health is in notebook 04, skew and spill in 05. Each later check follows the same findings format.
- No tables are created, so findings are not saved and there is no trend history.
- `system.query.history` is not used, because job-cluster tasks have no rows there.
- The dashboard is published without embedded credentials. Viewers need read access to the system tables.

## Troubleshooting

- **Column not found:** system table schemas differ by workspace. Send the error text and the table name.
- **Dashboard creation rejected:** copy the printed error. The widget JSON follows the standard export shape and may need a small fix.
- **Genie space rejected:** the error names the table or field. Remove that table from `TABLES` in 03 and re-run.
- **`%run` fails:** make sure all three notebooks are in the same folder.
- **Empty results:** widen `lookback_days` or change `name_filter`.
