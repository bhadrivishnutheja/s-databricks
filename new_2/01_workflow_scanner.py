# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Workflow Optimization Scanner (POC v1)
# MAGIC Reads system tables only. **Creates no catalogs, schemas or tables.** Results are temp views and `display()` output.
# MAGIC Run on a cluster with access to `system.lakeflow`, `system.compute` and `system.billing`.
# MAGIC Cost is DBU cost at list price times the markup. It excludes AWS infrastructure cost.
# MAGIC Notebooks 02 and 03 `%run` this notebook with `RUN_SCAN = False` to reuse its queries without re-running the scan.
# MAGIC Scope is set by widgets: workspace, DPL or job selector, optional Git repo, optional cluster tag. POC default = current workspace, one DPL.
# MAGIC To scan everything later: workspace_scope = all, and clear the other filters.
# MAGIC Verify system table column names against your workspace if a cell fails.

# COMMAND ----------
# Shared switch: notebooks 02 and 03 set RUN_SCAN = False before they %run this notebook.
RUN_SCAN = globals().get("RUN_SCAN", True)

dbutils.widgets.dropdown("workspace_scope", "current", ["current", "list", "all"], "Workspaces to scan")
dbutils.widgets.text("workspace_ids", "", "Workspace IDs (comma separated, when scope = list)")
dbutils.widgets.text("name_filter", "ptacts", "DPL or job selector: job name or tag contains (blank = all)")
dbutils.widgets.text("repo_filter", "", "Git repo URL contains (blank = any; current workspace only)")
dbutils.widgets.text("cluster_tag_filter", "", "Cluster tag as key=value, e.g. SubComponent=IDH-PTACTS (blank = any)")
dbutils.widgets.text("lookback_days", "30", "Lookback days")
dbutils.widgets.text("price_markup", "1.093", "Contract markup on list price")
dbutils.widgets.text("fail_rate", "0.2", "Failure rate threshold")
dbutils.widgets.text("low_cpu_pct", "15", "Low worker CPU % threshold")
dbutils.widgets.text("min_dbr_major", "15", "Minimum DBR major version")
dbutils.widgets.text("required_tags", "Component,SubGroup,ComponentID", "Required cluster tags")
dbutils.widgets.text("extra_findings_path", "", "Volume folder with extra findings (JSON lines) from notebooks 04+, blank = none")
dbutils.widgets.text("ai_endpoint", "", "Optional ai_query endpoint (blank = skip)")
dbutils.widgets.text("report_file", "", "Optional: save the report as HTML, e.g. /Volumes/<cat>/<schema>/<vol>/workflow_report.html")

NAME = dbutils.widgets.get("name_filter").lower().replace("'", "")
DAYS = int(dbutils.widgets.get("lookback_days"))
MARKUP = float(dbutils.widgets.get("price_markup"))
FAIL = float(dbutils.widgets.get("fail_rate"))
LOWCPU = float(dbutils.widgets.get("low_cpu_pct"))
MINDBR = int(dbutils.widgets.get("min_dbr_major"))
TAGS = [t.strip() for t in dbutils.widgets.get("required_tags").split(",") if t.strip()]
EP = dbutils.widgets.get("ai_endpoint").strip()
EXTRA = dbutils.widgets.get("extra_findings_path").strip().rstrip("/")

# COMMAND ----------
# Column differences between workspaces: task runs expose compute ids in one of two shapes.
tcols = spark.table("system.lakeflow.job_task_run_timeline").columns
ids_expr = "compute_ids" if "compute_ids" in tcols else "transform(compute, c -> c.id)"
# Effective list price (account-level list price) when the workspace has it, else the default list price.
_pfields = spark.table("system.billing.list_prices").schema["pricing"].dataType.fieldNames()
price_expr = "COALESCE(p.pricing.effective_list.default, p.pricing.default)" if "effective_list" in _pfields else "p.pricing.default"
# Owner shown on each fix card: the identity the job runs as, when system.lakeflow.jobs has it.
owner_expr = "run_as" if "run_as" in spark.table("system.lakeflow.jobs").columns else "CAST(NULL AS STRING)"
src_expr = "c.cluster_source" if "cluster_source" in spark.table("system.compute.clusters").columns else "CAST(NULL AS STRING)"

missing_tags = " OR ".join([f"NOT array_contains(map_keys(cluster_tags), '{t}')" for t in TAGS]) or "FALSE"

Q = {}

def current_workspace_id():
    try:
        return int(dbutils.notebook.entry_point.getDbutils().notebook().getContext().workspaceId().get())
    except Exception:
        return int(spark.conf.get("spark.databricks.clusterUsageTags.clusterOwnerOrgId"))

WS_SCOPE = dbutils.widgets.get("workspace_scope")
if WS_SCOPE == "current":
    WS_IDS = [current_workspace_id()]
elif WS_SCOPE == "list":
    WS_IDS = [int(x) for x in dbutils.widgets.get("workspace_ids").replace(" ", "").split(",") if x]
else:
    WS_IDS = []
ws_sql = f"AND workspace_id IN ({', '.join(str(i) for i in WS_IDS)})" if WS_IDS else ""

def jobs_sql(extra=""):
    return f"""
SELECT workspace_id, job_id, name AS job_name, tags, CAST({owner_expr} AS STRING) AS owner
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY workspace_id, job_id ORDER BY change_time DESC) AS rn
  FROM system.lakeflow.jobs
)
WHERE rn = 1 AND delete_time IS NULL {ws_sql} {extra}
  AND (lower(name) LIKE '%{NAME}%' OR exists(map_values(tags), v -> lower(v) LIKE '%{NAME}%'))
"""

# Optional repo filter: the Jobs API knows each job's Git repo (system tables do not), and sees this workspace only.
REPO = dbutils.widgets.get("repo_filter").strip().lower().replace("'", "")
REPO_MAP = []
repo_sql = ""
if REPO:
    from databricks.sdk import WorkspaceClient
    _w = WorkspaceClient()
    _cur = current_workspace_id()
    keep = []
    for r in spark.sql(jobs_sql(f"AND workspace_id = {_cur}")).select("job_id", "job_name").collect():
        try:
            gs = _w.jobs.get(job_id=int(r["job_id"])).settings.git_source
        except Exception:
            gs = None
        url = (gs.git_url if gs else "") or ""
        if REPO in url.lower():
            keep.append(str(r["job_id"]))
            REPO_MAP.append((str(r["job_id"]), r["job_name"], url, (gs.git_branch if gs and gs.git_branch else "")))
    if keep:
        repo_sql = f"AND workspace_id = {_cur} AND CAST(job_id AS STRING) IN (" + ", ".join(f"'{k}'" for k in keep) + ")"
    else:
        repo_sql = "AND 1 = 0"
        print(f"repo_filter '{REPO}' matched no jobs in this workspace.")

CT = dbutils.widgets.get("cluster_tag_filter").strip()
tag_where = ""
if "=" in CT:
    _k, _v = [x.strip().replace("'", "") for x in CT.split("=", 1)]
    tag_where = f"WHERE try_element_at(c.tags, '{_k}') = '{_v}'"

_ws_txt = {"current": "current workspace", "list": "workspaces " + ",".join(str(i) for i in WS_IDS), "all": "all workspaces"}[WS_SCOPE]
_parts = [f"jobs matching '{NAME}'" if NAME else "all jobs", _ws_txt]
if REPO:
    _parts.append(f"repo contains '{REPO}'")
if tag_where:
    _parts.append(f"cluster tag {CT}")
SCOPE_TEXT = ", ".join(_parts)

Q["jobs_f"] = jobs_sql(repo_sql)

Q["task_runs"] = f"""
SELECT t.workspace_id, t.job_id, j.job_name, t.job_run_id, t.task_run_id, t.task_key,
       t.start_time, t.end_time, t.result_state, t.cluster_ids
FROM (
  SELECT workspace_id, job_id, job_run_id, run_id AS task_run_id, task_key,
         min(period_start_time) AS start_time, max(period_end_time) AS end_time,
         max(result_state) AS result_state,
         array_distinct(flatten(collect_list({ids_expr}))) AS cluster_ids
  FROM system.lakeflow.job_task_run_timeline
  WHERE period_start_time >= current_timestamp() - INTERVAL {DAYS} DAYS
  GROUP BY 1, 2, 3, 4, 5
) t
JOIN jobs_f j ON t.workspace_id = j.workspace_id AND CAST(t.job_id AS STRING) = CAST(j.job_id AS STRING)
"""

Q["run_cost"] = f"""
SELECT u.workspace_id, u.usage_metadata.job_id AS job_id, u.usage_metadata.job_run_id AS job_run_id,
       SUM(u.usage_quantity * {price_expr}) * {MARKUP} AS cost_usd,
       COUNT_IF({price_expr} IS NULL) AS unpriced_rows
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices p
  ON u.account_id = p.account_id AND u.sku_name = p.sku_name AND u.cloud = p.cloud AND u.usage_unit = p.usage_unit
 AND u.usage_end_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
WHERE u.usage_date >= date_sub(current_date(), {DAYS})
  AND u.usage_metadata.job_run_id IS NOT NULL AND u.usage_unit = 'DBU'
GROUP BY 1, 2, 3
"""

# Job-run cost is split across its tasks by how long each task ran.
Q["task_cost"] = """
SELECT r.workspace_id, r.job_id, r.job_name, r.job_run_id, r.task_run_id, r.task_key, r.result_state,
       (unix_timestamp(r.end_time) - unix_timestamp(r.start_time)) / 60.0 AS dur_min,
       c.cost_usd * (unix_timestamp(r.end_time) - unix_timestamp(r.start_time))
         / NULLIF(SUM(unix_timestamp(r.end_time) - unix_timestamp(r.start_time))
                  OVER (PARTITION BY r.workspace_id, r.job_run_id), 0) AS task_cost_usd
FROM task_runs r
LEFT JOIN run_cost c
  ON r.workspace_id = c.workspace_id AND CAST(r.job_run_id AS STRING) = CAST(c.job_run_id AS STRING)
"""

# Tasks sharing a cluster overlap in time, so these numbers describe the cluster during the task window.
Q["node_metrics"] = """
SELECT tr.workspace_id, tr.task_run_id, MAX(tr.cluster_id) AS cluster_id,
       avg(IF(n.driver, n.cpu_user_percent + n.cpu_system_percent, NULL)) AS driver_cpu,
       avg(IF(NOT n.driver, n.cpu_user_percent + n.cpu_system_percent, NULL)) AS worker_cpu,
       avg(IF(NOT n.driver, n.mem_used_percent, NULL)) AS worker_mem,
       max(IF(n.driver, n.mem_used_percent, NULL)) AS driver_mem_max,
       count(DISTINCT IF(NOT n.driver, n.instance_id, NULL)) AS worker_instances
FROM (
  SELECT workspace_id, task_run_id, start_time, end_time, explode(cluster_ids) AS cluster_id
  FROM task_runs WHERE size(cluster_ids) > 0
) tr
JOIN system.compute.node_timeline n
  ON n.workspace_id = tr.workspace_id AND n.cluster_id = tr.cluster_id
 AND n.start_time < tr.end_time AND n.end_time > tr.start_time
GROUP BY 1, 2
"""

Q["cluster_cfg"] = """
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY workspace_id, cluster_id ORDER BY change_time DESC) AS rn
  FROM system.compute.clusters
) WHERE rn = 1
"""

Q["task_summary"] = """
SELECT t.workspace_id, t.job_id, t.job_name, t.task_key,
       COUNT(*) AS runs,
       COUNT(DISTINCT t.job_run_id) AS job_runs,
       SUM(CASE WHEN t.result_state IN ('FAILED', 'ERROR', 'TIMED_OUT') THEN 1 ELSE 0 END) AS failed_runs,
       ROUND(AVG(t.dur_min), 1) AS avg_min,
       ROUND(percentile(t.dur_min, 0.5), 1) AS p50_min,
       ROUND(percentile(t.dur_min, 0.95), 1) AS p95_min,
       ROUND(SUM(t.task_cost_usd), 2) AS cost_usd,
       ROUND(AVG(n.driver_cpu), 1) AS driver_cpu,
       ROUND(AVG(n.worker_cpu), 1) AS worker_cpu,
       ROUND(AVG(n.worker_mem), 1) AS worker_mem,
       MAX(n.worker_instances) AS max_worker_instances,
       MAX(n.cluster_id) AS cluster_id
FROM task_cost t
LEFT JOIN node_metrics n ON t.workspace_id = n.workspace_id AND t.task_run_id = n.task_run_id
GROUP BY 1, 2, 3, 4
"""

Q["task_enriched"] = f"""
SELECT s.*, c.dbr_version, c.worker_node_type, c.worker_count,
       c.min_autoscale_workers, c.max_autoscale_workers, c.tags AS cluster_tags, {src_expr} AS cluster_source,
       ROUND(s.cost_usd / NULLIF(SUM(s.cost_usd) OVER (), 0), 3) AS cost_share
FROM task_summary s
LEFT JOIN cluster_cfg c ON s.workspace_id = c.workspace_id AND s.cluster_id = c.cluster_id
{tag_where}
"""

Q["rule_findings"] = f"""
SELECT workspace_id, job_name, task_key, 'HIGH_FAILURE_RATE' AS rule_id, 'High' AS severity, cost_usd,
       CONCAT(failed_runs, ' of ', runs, ' runs failed') AS evidence,
       'Fix the root cause before adding retries, and check which downstream tasks get skipped.' AS recommendation
FROM task_enriched WHERE runs >= 5 AND failed_runs / runs >= {FAIL}
UNION ALL
SELECT workspace_id, job_name, task_key, 'LOW_CPU_HIGH_AUTOSCALE', 'Medium', cost_usd,
       CONCAT('Worker CPU ', worker_cpu, '% with max workers ', COALESCE(max_autoscale_workers, worker_count)),
       'Lower max workers and trial a smaller node type. Check whether time goes to an external sink or the driver.'
FROM task_enriched WHERE worker_cpu < {LOWCPU} AND COALESCE(max_autoscale_workers, worker_count) >= 8
UNION ALL
SELECT workspace_id, job_name, task_key, 'SPOT_CHURN', 'Medium', cost_usd,
       CONCAT(max_worker_instances, ' worker instances vs max ', COALESCE(max_autoscale_workers, worker_count)),
       'Instances exceeded the max, so nodes were replaced. Review spot settings and write or shuffle parallelism.'
FROM task_enriched WHERE max_worker_instances > COALESCE(max_autoscale_workers, worker_count)
UNION ALL
SELECT workspace_id, job_name, task_key, 'COST_CONCENTRATION', 'Medium', cost_usd,
       CONCAT('Task is ', ROUND(cost_share * 100), '% of cost across scanned jobs'),
       'Start right-sizing and tuning here. Check CPU, skew and sink settings for this task.'
FROM task_enriched WHERE cost_share >= 0.25
UNION ALL
SELECT workspace_id, job_name, task_key, 'DBR_DRIFT', 'Low', cost_usd,
       CONCAT('Runtime ', dbr_version),
       'Move to a current LTS runtime for performance and support.'
FROM task_enriched WHERE CAST(regexp_extract(dbr_version, '^([0-9]+)', 1) AS INT) < {MINDBR}
UNION ALL
SELECT workspace_id, job_name, task_key, 'MISSING_CLUSTER_TAGS', 'Low', cost_usd,
       'Missing one or more required cluster tags',
       'Add the required tags in the job cluster definition so cost can be attributed.'
FROM task_enriched WHERE cluster_tags IS NOT NULL AND ({missing_tags})
UNION ALL
SELECT workspace_id, job_name, task_key, 'RUNTIME_VARIANCE', 'Low', cost_usd,
       CONCAT('p50 ', p50_min, ' min, p95 ', p95_min, ' min'),
       'Correlate runtime with input volume per run. Look for skew or throttling on the sink.'
FROM task_enriched WHERE runs >= 5 AND p95_min >= 5 AND p95_min >= 5 * NULLIF(p50_min, 0)
UNION ALL
SELECT workspace_id, job_name, task_key, 'RETRIES', 'Medium', cost_usd,
       CONCAT(runs - job_runs, ' extra attempts across ', job_runs, ' job runs'),
       'Each retry re-runs the whole task and is paid again. Fix the cause of the first failure, then lower max_retries.'
FROM task_enriched WHERE job_runs >= 3 AND runs - job_runs >= 2 AND (runs - job_runs) / job_runs >= 0.1
UNION ALL
SELECT workspace_id, job_name, task_key, 'ALL_PURPOSE_CLUSTER', 'Medium', cost_usd,
       CONCAT('Runs on all-purpose cluster ', cluster_id, ' (', cluster_source, '), so its cost is not counted for this job'),
       'Move the task to job compute or serverless jobs. All-purpose DBUs cost more and cannot be tied to the job.'
FROM task_enriched WHERE cluster_source IN ('UI', 'API')
"""

def _has_json(p):
    try:
        return any(f.name.endswith(".json") for f in dbutils.fs.ls(p))
    except Exception:
        return False

EXTRA_COLS = "workspace_id BIGINT, job_name STRING, task_key STRING, rule_id STRING, severity STRING, cost_usd DOUBLE, evidence STRING, recommendation STRING"
if EXTRA and _has_json(EXTRA):
    Q["extra_findings"] = f"SELECT * FROM read_files('{EXTRA}', format => 'json', schema => '{EXTRA_COLS}')"
else:
    Q["extra_findings"] = ("SELECT CAST(NULL AS BIGINT) AS workspace_id, CAST(NULL AS STRING) AS job_name, CAST(NULL AS STRING) AS task_key, "
                           "CAST(NULL AS STRING) AS rule_id, CAST(NULL AS STRING) AS severity, CAST(NULL AS DOUBLE) AS cost_usd, "
                           "CAST(NULL AS STRING) AS evidence, CAST(NULL AS STRING) AS recommendation WHERE 1 = 0")

# Every check, in this notebook or notebooks 04+, ends up in this one findings view with the same columns.
Q["findings"] = "SELECT * FROM rule_findings UNION ALL SELECT * FROM extra_findings"

# ---------- Report layer: what engineers read ----------
# Plain-language name, area and "how you will know it worked" for every rule. Engineers never see rule ids.
# A new check (notebook 06+) adds one line here. Text must not contain ';' or quotes.
RULES = {
    "HIGH_FAILURE_RATE":      ("Fails often",                          "Reliability", "Next scan: no failed runs for this task"),
    "RETRIES":                ("Retries (work paid for twice)",        "Reliability", "Next scan: no extra attempts"),
    "RUNTIME_VARIANCE":       ("Run time jumps around",                "Reliability", "Next scan: p95 run time within 2x of the median"),
    "LOW_CPU_HIGH_AUTOSCALE": ("Workers mostly idle (cluster too big)", "Compute",    "Next scan: worker CPU above 30% and lower cost per successful run"),
    "SPOT_CHURN":             ("Spot nodes keep getting replaced",     "Compute",     "Next scan: worker instances stay at or under max workers"),
    "DBR_DRIFT":              ("Old Databricks runtime",               "Compute",     "Next scan: runtime at or above the minimum version"),
    "ALL_PURPOSE_CLUSTER":    ("Runs on an all-purpose cluster",       "Cost",        "Next scan: task runs on job compute and its cost shows here"),
    "COST_CONCENTRATION":     ("Biggest share of the cost",            "Cost",        "Next scan: lower cost per successful run for this job"),
    "MISSING_CLUSTER_TAGS":   ("Missing cost tags",                    "Cost",        "Next scan: all required tags present"),
    "SMALL_FILES":            ("Too many small files",                 "Tables",      "Next run of 04: average file size above the threshold"),
    "NOT_OPTIMIZED":          ("Table not optimized recently",         "Tables",      "Next run of 04: OPTIMIZE inside the window"),
    "NOT_VACUUMED":           ("Table not vacuumed recently",          "Tables",      "Next run of 04: VACUUM inside the window"),
    "NO_CLUSTERING":          ("Large table with no clustering",       "Tables",      "Next run of 04: clustering columns set"),
    "FULL_RELOAD":            ("Full reload instead of incremental",   "Tables",      "Next run of 04: no overwrites, and cost per run follows new data volume"),
    "CDF_OFF":                ("Change data feed off",                 "Tables",      "Next run of 04: change data feed on"),
    "AUTO_OPTIMIZE_OFF":      ("Auto-compaction off",                  "Tables",      "Next run of 04: auto-optimize properties on"),
    "DATA_SKEW":              ("Data skew (a few tasks much slower)",  "Spark",       "Next run of 05: slowest task under 5x the median"),
    "DISK_SPILL":             ("Spills to disk",                       "Spark",       "Next run of 05: no stage spills over the threshold"),
}
Q["rule_names"] = ("SELECT * FROM VALUES " + ", ".join(f"('{k}', '{t}', '{a}')" for k, (t, a, _) in RULES.items())
                   + " AS r(rule_id, issue, area)")

# One row per problem, in plain words. Rows with the same job, issue and evidence are merged
# (for example "Old Databricks runtime" on 9 tasks of one job is one row that lists the tasks).
Q["issues"] = """
SELECT priority, job, area, issue,
       CASE WHEN size(places) <= 4 THEN array_join(places, ', ')
            ELSE concat(array_join(slice(places, 1, 4), ', '), ' and ', size(places) - 4, ' more') END AS where_found,
       what_we_saw, what_to_do,
       CASE WHEN cost > 0 THEN ROUND(cost, 2) END AS task_cost_usd,
       priority_rank, rule_id, workspace_id
FROM (
  SELECT f.workspace_id, f.job_name AS job, f.rule_id, f.severity AS priority,
         CASE f.severity WHEN 'High' THEN 1 WHEN 'Medium' THEN 2 ELSE 3 END AS priority_rank,
         COALESCE(r.issue, initcap(replace(lower(f.rule_id), '_', ' '))) AS issue,
         COALESCE(r.area, 'Other') AS area,
         f.evidence AS what_we_saw, f.recommendation AS what_to_do,
         array_sort(collect_set(f.task_key)) AS places,
         SUM(f.cost_usd) AS cost
  FROM findings f LEFT JOIN rule_names r ON f.rule_id = r.rule_id
  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9
)
"""

# Job runs and their final result, from the job run timeline (retries inside a run do not count as extra runs).
Q["job_runs"] = f"""
SELECT r.workspace_id, r.job_id, j.job_name, j.owner, r.job_run_id, r.result_state
FROM (
  SELECT workspace_id, job_id, run_id AS job_run_id, max(result_state) AS result_state
  FROM system.lakeflow.job_run_timeline
  WHERE period_start_time >= current_timestamp() - INTERVAL {DAYS} DAYS
  GROUP BY 1, 2, 3
) r
JOIN jobs_f j ON r.workspace_id = j.workspace_id AND CAST(r.job_id AS STRING) = CAST(j.job_id AS STRING)
"""

# One row per job: a status, the money, the runs, the owner and its issues in priority order.
Q["job_summary"] = """
SELECT CASE WHEN i.high > 0 THEN 'Fix now' WHEN i.medium > 0 THEN 'Review'
            WHEN i.n > 0 THEN 'Minor' ELSE 'OK' END AS status,
       j.job_name AS job, j.cost_usd, COALESCE(r.runs, 0) AS runs, COALESCE(r.succeeded, 0) AS successful_runs,
       j.failed_task_runs,
       CASE WHEN r.succeeded > 0 THEN ROUND(j.cost_usd / r.succeeded, 2) END AS cost_per_success_usd,
       COALESCE(r.owner, '-') AS owner,
       COALESCE(i.n, 0) AS issues,
       COALESCE(i.main_issues, '-') AS main_issues,
       CASE WHEN i.high > 0 THEN 1 WHEN i.medium > 0 THEN 2 WHEN i.n > 0 THEN 3 ELSE 4 END AS status_rank,
       j.workspace_id
FROM (
  SELECT workspace_id, job_name, ROUND(SUM(cost_usd), 2) AS cost_usd, SUM(failed_runs) AS failed_task_runs
  FROM task_enriched GROUP BY 1, 2
) j
LEFT JOIN (
  SELECT workspace_id, job_name, COUNT(*) AS runs, COUNT_IF(result_state = 'SUCCEEDED') AS succeeded, MAX(owner) AS owner
  FROM job_runs GROUP BY 1, 2
) r ON j.workspace_id = r.workspace_id AND j.job_name = r.job_name
LEFT JOIN (
  SELECT workspace_id, job,
         SUM(n) AS n, SUM(IF(rank = 1, n, 0)) AS high, SUM(IF(rank = 2, n, 0)) AS medium,
         array_join(transform(array_sort(collect_list(named_struct('r', rank, 'i', issue))), x -> x.i), '; ') AS main_issues
  FROM (SELECT workspace_id, job, issue, MIN(priority_rank) AS rank, COUNT(*) AS n FROM issues GROUP BY 1, 2, 3)
  GROUP BY 1, 2
) i ON j.workspace_id = i.workspace_id AND j.job_name = i.job
"""

ORDER = ["jobs_f", "task_runs", "run_cost", "task_cost", "node_metrics",
         "cluster_cfg", "task_summary", "task_enriched", "rule_findings", "extra_findings", "findings",
         "rule_names", "issues", "job_runs", "job_summary"]

# The same simple tables are used by this notebook, the dashboard (02) and the Genie space (03).
JOBS_SQL = """SELECT status, job, cost_usd, runs, failed_task_runs, cost_per_success_usd, owner, main_issues
FROM job_summary ORDER BY cost_usd DESC, status_rank"""
ISSUES_SQL = """SELECT priority, job, issue, where_found, what_we_saw, what_to_do, task_cost_usd
FROM issues ORDER BY priority_rank, task_cost_usd DESC NULLS LAST, job"""
TASK_DETAILS_SQL = """SELECT job_name AS job, task_key AS task, runs, failed_runs, avg_min, p95_min,
       ROUND(cost_usd, 2) AS cost_usd, worker_cpu AS worker_cpu_pct, worker_mem AS worker_mem_pct,
       driver_cpu AS driver_cpu_pct, max_worker_instances AS workers_seen,
       dbr_version AS runtime, worker_node_type AS node_type
FROM task_enriched ORDER BY cost_usd DESC"""

def show_findings(records):
    """Notebooks 04+ call this to show their findings in the same plain columns as the report."""
    rank = {"High": 1, "Medium": 2}
    rows = [(r["severity"], r["job_name"], RULES.get(r["rule_id"], (r["rule_id"],))[0], r["task_key"],
             r["evidence"], r["recommendation"]) for r in sorted(records, key=lambda r: rank.get(r["severity"], 3))]
    display(spark.createDataFrame(rows, "priority string, job string, issue string, where_found string, "
                                        "what_we_saw string, what_to_do string"))


# ---------- The engineer report: job cards that open into a fix card ----------
import html as _html

_CSS = """
<style>
.wr{font-family:-apple-system,Segoe UI,Roboto,Helvetica,Arial,sans-serif;color:#1f2328;max-width:900px;line-height:1.45}
.wr h2{font-size:20px;margin:0 0 4px}.wr .scope{color:#59636e;font-size:13px;margin-bottom:14px}
.wr .kpis{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:16px}
.wr .kpi{background:#f3f4f6;border-radius:12px;padding:12px 14px}.wr .kpi .l{color:#59636e;font-size:13px}
.wr .kpi .v{font-size:24px;font-weight:600;margin-top:2px}
.wr .hint{color:#59636e;font-size:13px;margin:6px 0 8px}
.wr details{border:1px solid #d0d7de;border-radius:12px;margin:0 0 10px;background:#fff}
.wr summary{list-style:none;cursor:pointer;padding:12px 16px}.wr summary::-webkit-details-marker{display:none}
.wr details[open] summary{border-bottom:1px solid #eaeef2}
.wr .top{display:flex;justify-content:space-between;gap:12px;font-size:16px}.wr .top b{font-weight:600}
.wr .sub{color:#59636e;font-size:13px;margin:2px 0 6px}
.wr .chip{display:inline-block;border-radius:8px;padding:2px 10px;margin:2px 6px 2px 0;font-size:13px}
.wr .High{background:#fde8e8;color:#a61b1b}.wr .Medium{background:#fdf1dc;color:#8a5a00}.wr .Low{background:#eef0f2;color:#4a5260}
.wr .OK{background:#e6f4ea;color:#1a7f37}
.wr .fix{padding:6px 16px 14px}.wr .fix h3{font-size:16px;margin:8px 0 4px}
.wr .fix h4{color:#59636e;font-size:13px;font-weight:600;margin:12px 0 2px}.wr .fix ul{margin:2px 0 0 18px;padding:0}
.wr .fix p{margin:2px 0}.wr .note{color:#59636e;font-size:12px;margin-top:12px}
</style>"""

def _e(x):
    return _html.escape("" if x is None else str(x))

def _usd(x):
    return "-" if x is None else f"${x:,.2f}"

def build_report(max_items=6):
    """HTML report from job_summary and issues. Same data as the tables, laid out for engineers."""
    jobs = [r.asDict() for r in spark.sql("SELECT * FROM job_summary ORDER BY cost_usd DESC, status_rank").collect()]
    issues = [r.asDict() for r in spark.sql(
        "SELECT * FROM issues ORDER BY priority_rank, task_cost_usd DESC NULLS LAST").collect()]
    unpriced = spark.sql("SELECT COALESCE(SUM(unpriced_rows), 0) AS n FROM run_cost").first()["n"]
    by_job = {}
    for i in issues:
        by_job.setdefault((i["workspace_id"], i["job"]), []).append(i)

    total = sum(j["cost_usd"] or 0 for j in jobs)
    top_share = f"{(jobs[0]['cost_usd'] or 0) / total:.0%}" if jobs and total else "-"
    kpis = [(f"Est. cost, {DAYS} days", _usd(total)), ("Top job share", top_share),
            ("Failed task runs", f"{sum(j['failed_task_runs'] or 0 for j in jobs):,}"),
            ("Jobs to fix now", str(sum(1 for j in jobs if j["status"] == "Fix now")))]
    out = [_CSS, '<div class="wr">', "<h2>Workflow health report</h2>",
           f'<div class="scope">{_e(SCOPE_TEXT)}, last {DAYS} days</div><div class="kpis">']
    out += [f'<div class="kpi"><div class="l">{_e(l)}</div><div class="v">{_e(v)}</div></div>' for l, v in kpis]
    out.append('</div><div class="hint">Top jobs by estimated cost. Tap a job to see what to fix.</div>')

    opened = False
    for j in jobs:
        its = by_job.get((j["workspace_id"], j["job"]), [])
        seen, chips = set(), []
        for i in its:
            if i["issue"] not in seen:
                seen.add(i["issue"])
                chips.append(f'<span class="chip {_e(i["priority"])}">{_e(i["issue"])}</span>')
        if not chips:
            chips = ['<span class="chip OK">no issues found</span>']
        runs = f'{j["runs"]} run{"s" if j["runs"] != 1 else ""}, {j["failed_task_runs"]} failed task run{"s" if j["failed_task_runs"] != 1 else ""}'
        if j["cost_per_success_usd"] is not None:
            runs += f', {_usd(j["cost_per_success_usd"])} per successful run'
        is_open = " open" if its and not opened else ""
        opened = opened or bool(its)
        out.append(f'<details{is_open}><summary><div class="top"><b>{_e(j["job"])}</b><b>{_usd(j["cost_usd"])}</b></div>'
                   f'<div class="sub">{_e(runs)}</div><div>{"".join(chips)}</div></summary>')
        if its:
            headline = ", ".join(list(dict.fromkeys(i["issue"].lower() for i in its))[:2])
            ev = [f"<li><b>{_e(i['where_found'])}</b>: {_e(i['what_we_saw'])}</li>" for i in its[:max_items]]
            if len(its) > max_items:
                ev.append(f"<li>and {len(its) - max_items} more in the What to fix table below</li>")
            fixes = [f"<li>{_e(f)}</li>" for f in dict.fromkeys(i["what_to_do"] for i in its)][:max_items]
            checks = list(dict.fromkeys(RULES[i["rule_id"]][2] for i in its if i["rule_id"] in RULES))
            out.append(f'<div class="fix"><h3>{_e(j["job"])}: {_e(headline)}</h3>'
                       f'<h4>Evidence</h4><ul>{"".join(ev)}</ul>'
                       f'<h4>Suggested fix</h4><ul>{"".join(fixes)}</ul>'
                       f'<h4>Owner</h4><p>{_e(j["owner"])}</p>'
                       f'<h4>How you will know it worked</h4><ul>{"".join(f"<li>{_e(c)}</li>" for c in checks) or "<li>Next scan: the issue is gone</li>"}</ul></div>')
        out.append("</details>")
    out.append('<div class="note">Estimated cost = DBU list price x contract markup. It is what the job cost, not the saving, '
               'and it is not an invoice total. Classic compute also has separate cloud VM cost.')
    if unpriced:
        out.append(f" {unpriced:,} usage rows had no list price and are not in the cost.")
    out.append("</div></div>")
    return "".join(out)

import hashlib, json

def hid(s):
    return hashlib.md5(s.encode()).hexdigest()

def dq(final_sql, upto):
    """Self-contained SQL: every view up to `upto` as a CTE chain, followed by final_sql."""
    ctes = ",\n".join(f"{k} AS ({Q[k]})" for k in ORDER[:ORDER.index(upto) + 1])
    return f"WITH {ctes}\n{final_sql}"

# COMMAND ----------
if RUN_SCAN:
    for k in ORDER:
        spark.sql(Q[k]).createOrReplaceTempView(k)

    print(f"Scope: {SCOPE_TEXT}, last {DAYS} days")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Report
# MAGIC **Start here.** One card per job, most expensive first. Tap a job to see the evidence, the fix, the owner and how you will know it worked.
# MAGIC The tables below show the same data, if you want to sort or download it.

# COMMAND ----------
if RUN_SCAN:
    REPORT_HTML = build_report()
    displayHTML(REPORT_HTML)
    _rf = dbutils.widgets.get("report_file").strip()
    if _rf:
        try:
            import os
            os.makedirs(os.path.dirname(_rf), exist_ok=True)
            with open(_rf, "w") as f:
                f.write("<!DOCTYPE html><html><head><meta charset='utf-8'><title>Workflow health report</title></head><body>"
                        + REPORT_HTML + "</body></html>")
            print(f"Report saved to {_rf}. Share or download it; every card opens in any browser.")
        except Exception as e:
            print("Could not save the report:", e)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Jobs, most expensive first
# MAGIC **Fix now** = at least one High issue. **Review** = Medium issues. **Minor** = Low issues only. **OK** = nothing found.

# COMMAND ----------
if RUN_SCAN:
    display(spark.sql(JOBS_SQL))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. What to fix
# MAGIC One row per problem. **What we saw** is the evidence; **What to do** is the fix. `table:` in *where found* means the problem is on a table the job writes.

# COMMAND ----------
if RUN_SCAN:
    display(spark.sql(ISSUES_SQL))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Details (for digging in)
# MAGIC Per-task numbers behind the issues. CPU and memory are averages over the task's run time; tasks that share a cluster see the same cluster numbers.

# COMMAND ----------
if RUN_SCAN:
    display(spark.sql(TASK_DETAILS_SQL))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Scope
# MAGIC What this run covers. Use the widgets at the top to change it.

# COMMAND ----------
if RUN_SCAN:
    display(spark.sql("SELECT workspace_id, COUNT(*) AS jobs FROM jobs_f GROUP BY 1 ORDER BY 2 DESC"))
    if REPO_MAP:
        display(spark.createDataFrame(REPO_MAP, "job_id string, job_name string, git_url string, git_branch string"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Optional: AI explanation (runs only if an endpoint is set)
# MAGIC The rules above find the issues. The model only explains the fix in more detail, using the evidence text.

# COMMAND ----------
if RUN_SCAN:
    if EP:
        display(spark.sql(f"""
        SELECT priority, job, issue, where_found, what_we_saw,
               ai_query('{EP}', CONCAT('You are a Databricks performance engineer. In 3 short sentences give a specific fix. Issue: ',
                        issue, '. Evidence: ', what_we_saw)) AS ai_fix
        FROM issues ORDER BY priority_rank, task_cost_usd DESC NULLS LAST LIMIT 20"""))
    else:
        print("Skipped: set the ai_endpoint widget to a model serving endpoint you can use.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Dashboard datasets (manual option)
# MAGIC Notebook 02 deploys the dashboard for you. This prints the same self-contained queries if you prefer to paste them by hand.

# COMMAND ----------
if RUN_SCAN:
    for name, sql in [("jobs", JOBS_SQL), ("what_to_fix", ISSUES_SQL)]:
        print(f"-- ===== dataset: {name} =====")
        print(dq(sql, "job_summary"))
        print()
