# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Workflow Optimization Scanner (POC v1)
# MAGIC Reads system tables only. **Creates no catalogs, schemas or tables.** Results are temp views and `display()` output.
# MAGIC Run on a cluster with access to `system.lakeflow`, `system.compute` and `system.billing`.
# MAGIC Cost is DBU cost at list price times the markup. It excludes AWS infrastructure cost.
# MAGIC Notebooks 02 and 03 `%run` this notebook with `RUN_SCAN = False` to reuse its queries without re-running the scan.
# MAGIC Verify system table column names against your workspace if a cell fails.

# COMMAND ----------
# Shared switch: notebooks 02 and 03 set RUN_SCAN = False before they %run this notebook.
RUN_SCAN = globals().get("RUN_SCAN", True)

dbutils.widgets.text("name_filter", "ptacts", "Job name or tag contains")
dbutils.widgets.text("lookback_days", "30", "Lookback days")
dbutils.widgets.text("price_markup", "1.093", "Contract markup on list price")
dbutils.widgets.text("fail_rate", "0.2", "Failure rate threshold")
dbutils.widgets.text("low_cpu_pct", "15", "Low worker CPU % threshold")
dbutils.widgets.text("min_dbr_major", "15", "Minimum DBR major version")
dbutils.widgets.text("required_tags", "Component,SubGroup,ComponentID", "Required cluster tags")
dbutils.widgets.text("ai_endpoint", "", "Optional ai_query endpoint (blank = skip)")

NAME = dbutils.widgets.get("name_filter").lower().replace("'", "")
DAYS = int(dbutils.widgets.get("lookback_days"))
MARKUP = float(dbutils.widgets.get("price_markup"))
FAIL = float(dbutils.widgets.get("fail_rate"))
LOWCPU = float(dbutils.widgets.get("low_cpu_pct"))
MINDBR = int(dbutils.widgets.get("min_dbr_major"))
TAGS = [t.strip() for t in dbutils.widgets.get("required_tags").split(",") if t.strip()]
EP = dbutils.widgets.get("ai_endpoint").strip()

# COMMAND ----------
# Column differences between workspaces: task runs expose compute ids in one of two shapes.
tcols = spark.table("system.lakeflow.job_task_run_timeline").columns
ids_expr = "compute_ids" if "compute_ids" in tcols else "transform(compute, c -> c.id)"

missing_tags = " OR ".join([f"NOT array_contains(map_keys(cluster_tags), '{t}')" for t in TAGS]) or "FALSE"

Q = {}

Q["jobs_f"] = f"""
SELECT workspace_id, job_id, name AS job_name, tags
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY workspace_id, job_id ORDER BY change_time DESC) AS rn
  FROM system.lakeflow.jobs
)
WHERE rn = 1 AND delete_time IS NULL
  AND (lower(name) LIKE '%{NAME}%' OR exists(map_values(tags), v -> lower(v) LIKE '%{NAME}%'))
"""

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
       SUM(u.usage_quantity * p.pricing.default) * {MARKUP} AS cost_usd
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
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
SELECT tr.workspace_id, tr.task_run_id, tr.cluster_id,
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
GROUP BY 1, 2, 3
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

Q["task_enriched"] = """
SELECT s.*, c.dbr_version, c.worker_node_type, c.worker_count,
       c.min_autoscale_workers, c.max_autoscale_workers, c.tags AS cluster_tags,
       ROUND(s.cost_usd / NULLIF(SUM(s.cost_usd) OVER (), 0), 3) AS cost_share
FROM task_summary s
LEFT JOIN cluster_cfg c ON s.workspace_id = c.workspace_id AND s.cluster_id = c.cluster_id
"""

Q["findings"] = f"""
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
"""

ORDER = ["jobs_f", "task_runs", "run_cost", "task_cost", "node_metrics",
         "cluster_cfg", "task_summary", "task_enriched", "findings"]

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

    print(f"Jobs in scope: {spark.table('jobs_f').count()}")
    display(spark.sql("""
    SELECT COUNT(DISTINCT job_id) AS jobs, COUNT(*) AS tasks, SUM(runs) AS task_runs,
           ROUND(SUM(cost_usd), 2) AS total_cost_usd, SUM(failed_runs) AS failed_runs
    FROM task_enriched"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Task summary (cost, reliability, CPU)

# COMMAND ----------
if RUN_SCAN:
    display(spark.sql("SELECT * EXCEPT (cluster_tags) FROM task_enriched ORDER BY cost_usd DESC"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Findings

# COMMAND ----------
if RUN_SCAN:
    display(spark.sql("""
    SELECT rule_id, severity, job_name, task_key, cost_usd, evidence, recommendation
    FROM findings
    ORDER BY CASE severity WHEN 'High' THEN 1 WHEN 'Medium' THEN 2 ELSE 3 END, cost_usd DESC"""))

# COMMAND ----------
if RUN_SCAN:
    display(spark.sql("SELECT rule_id, COUNT(*) AS findings, ROUND(SUM(cost_usd), 2) AS cost_usd FROM findings GROUP BY 1 ORDER BY 2 DESC"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Optional: AI explanation (runs only if an endpoint is set)
# MAGIC The rules above detect issues. The model only explains them, using the evidence text.

# COMMAND ----------
if RUN_SCAN:
    if EP:
        display(spark.sql(f"""
        SELECT rule_id, job_name, task_key, evidence,
               ai_query('{EP}', CONCAT('You are a Databricks performance engineer. In 3 sentences give a specific fix. Rule: ',
                        rule_id, '. Evidence: ', evidence)) AS ai_fix
        FROM findings ORDER BY cost_usd DESC LIMIT 20"""))
    else:
        print("Skipped: set the ai_endpoint widget to a model serving endpoint you can use.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Dashboard datasets (manual option)
# MAGIC Notebook 02 deploys the dashboard for you. This prints the same self-contained queries if you prefer to paste them by hand.

# COMMAND ----------
if RUN_SCAN:
    for name in ["task_enriched", "findings"]:
        print(f"-- ===== dataset: {name} =====")
        print(dq(f"SELECT * FROM {name}", name))
        print()
