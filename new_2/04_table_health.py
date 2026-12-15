# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Table health checks
# MAGIC Checks the Delta tables that the in-scope jobs read and write: optimized, compacted, vacuumed, change data feed, clustering, full reloads.
# MAGIC Findings use the same columns as notebook 01, so they appear in the same dashboard, notes and Genie answers.
# MAGIC **Creates no tables.** It writes one JSON-lines file to a Volume folder that notebook 01 reads (`extra_findings_path`).
# MAGIC Steps: run the first two cells, set the `extra_findings_path` widget to a Volume folder you can write to, then run the rest.
# MAGIC Needs `SELECT` on the tables (for `DESCRIBE DETAIL` and `DESCRIBE HISTORY`) and access to `system.access.table_lineage`.

# COMMAND ----------

RUN_SCAN = False  # reuse scope and queries from notebook 01 without running the scan

# COMMAND ----------
# MAGIC %run ./01_workflow_scanner

# COMMAND ----------

import os, json, datetime

dbutils.widgets.text("max_tables", "50", "Max tables to check (most written first)")
dbutils.widgets.text("optimize_days", "30", "Flag if no OPTIMIZE in this many days")
dbutils.widgets.text("vacuum_days", "14", "Flag if no VACUUM in this many days")
dbutils.widgets.text("small_file_mb", "32", "Flag average file size below this (MB)")
dbutils.widgets.text("min_files", "100", "Skip file-count checks below this many files")
dbutils.widgets.text("big_table_gb", "10", "Flag missing clustering above this size (GB)")
dbutils.widgets.text("overwrite_count", "5", "Flag full reloads at this many overwrites")

CFG = {
    "max_tables": int(dbutils.widgets.get("max_tables")),
    "optimize_days": int(dbutils.widgets.get("optimize_days")),
    "vacuum_days": int(dbutils.widgets.get("vacuum_days")),
    "small_file_mb": float(dbutils.widgets.get("small_file_mb")),
    "min_files": int(dbutils.widgets.get("min_files")),
    "big_table_gb": float(dbutils.widgets.get("big_table_gb")),
    "overwrite_count": int(dbutils.widgets.get("overwrite_count")),
}
OUT_DIR = dbutils.widgets.get("extra_findings_path").strip().rstrip("/")

def table_findings(d, m, readers_only_other, days, cfg):
    """d = DESCRIBE DETAIL as dict, m = history summary as dict. Returns (rule_id, severity, evidence, recommendation) tuples."""
    out = []
    files = d.get("numFiles") or 0
    size = d.get("sizeInBytes") or 0
    props = d.get("properties") or {}
    avg_mb = size / files / 1048576 if files else 0
    if files >= cfg["min_files"] and avg_mb < cfg["small_file_mb"]:
        out.append(("SMALL_FILES", "Medium", f"{files} files, average {avg_mb:.1f} MB",
                    "Turn on optimized writes and auto-compaction, and run OPTIMIZE on a schedule. Look for tiny micro-batch writes upstream."))
    if files >= cfg["min_files"] and (m.get("days_opt") is None or m["days_opt"] > cfg["optimize_days"]):
        last = "never in recent history" if m.get("days_opt") is None else f"{m['days_opt']} days ago"
        out.append(("NOT_OPTIMIZED", "Medium", f"Last OPTIMIZE {last}, {files} files",
                    "Run OPTIMIZE regularly, or turn on predictive optimization for managed tables."))
    if m.get("days_vac") is None or m["days_vac"] > cfg["vacuum_days"]:
        last = "never in recent history" if m.get("days_vac") is None else f"{m['days_vac']} days ago"
        out.append(("NOT_VACUUMED", "Low", f"Last VACUUM {last}",
                    "Run VACUUM on a schedule or use predictive optimization. Keep retention at or above the default unless you have a reason."))
    if size > cfg["big_table_gb"] * 1e9 and not d.get("clusteringColumns") and not d.get("partitionColumns"):
        out.append(("NO_CLUSTERING", "Medium", f"{size / 1e9:.0f} GB with no clustering or partitioning",
                    "Use liquid clustering on the most common filter and join columns."))
    if (m.get("overwrites") or 0) >= cfg["overwrite_count"]:
        out.append(("FULL_RELOAD", "Medium", f"{m['overwrites']} overwrites in the last {days} days",
                    "Replace overwrite loads with MERGE, Auto Loader or incremental processing, so cost follows the change and not the table size."))
    cdf = str(props.get("delta.enableChangeDataFeed", "false")).lower() == "true"
    if not cdf and readers_only_other:
        out.append(("CDF_OFF", "Low", "Change data feed is off and other jobs read this table",
                    "Enable delta.enableChangeDataFeed if the downstream jobs need incremental changes."))
    auto = [str(props.get(k, "false")).lower() == "true" for k in ("delta.autoOptimize.optimizeWrite", "delta.autoOptimize.autoCompact")]
    if (m.get("ops_recent") or 0) >= 20 and not any(auto):
        out.append(("AUTO_OPTIMIZE_OFF", "Low", f"{m['ops_recent']} operations in {days} days, auto-optimize properties off",
                    "Turn on delta.autoOptimize.optimizeWrite and autoCompact for frequently written tables."))
    return out

# COMMAND ----------

spark.sql(Q["jobs_f"]).createOrReplaceTempView("jobs_f")

# Tables touched by in-scope jobs. Check the column names of system.access.table_lineage if this fails.
spark.sql(f"""
SELECT j.workspace_id, j.job_name, l.table_name, l.is_write, l.n
FROM (
  SELECT workspace_id, CAST(entity_metadata.job_info.job_id AS STRING) AS job_id,
         source_table_full_name AS table_name, false AS is_write, COUNT(*) AS n
  FROM system.access.table_lineage
  WHERE event_date >= date_sub(current_date(), {DAYS}) AND entity_metadata.job_info.job_id IS NOT NULL
    AND source_table_full_name IS NOT NULL
  GROUP BY 1, 2, 3
  UNION ALL
  SELECT workspace_id, CAST(entity_metadata.job_info.job_id AS STRING), target_table_full_name, true, COUNT(*)
  FROM system.access.table_lineage
  WHERE event_date >= date_sub(current_date(), {DAYS}) AND entity_metadata.job_info.job_id IS NOT NULL
    AND target_table_full_name IS NOT NULL
  GROUP BY 1, 2, 3
) l
JOIN jobs_f j ON l.workspace_id = j.workspace_id AND l.job_id = CAST(j.job_id AS STRING)
WHERE l.table_name RLIKE '^[^.]+[.][^.]+[.][^.]+$'
  AND l.table_name NOT LIKE 'system.%' AND l.table_name NOT LIKE '%.information_schema.%'
""").createOrReplaceTempView("lineage_in_scope")

tables = [r["table_name"] for r in spark.sql(f"""
SELECT table_name FROM lineage_in_scope GROUP BY table_name
ORDER BY SUM(CASE WHEN is_write THEN n ELSE 0 END) DESC, SUM(n) DESC LIMIT {CFG['max_tables']}""").collect()]
print(f"Scope: {SCOPE_TEXT}")
print(f"Tables to check: {len(tables)}")

# COMMAND ----------

jobs_by_table = {}
for r in spark.table("lineage_in_scope").collect():
    jobs_by_table.setdefault(r["table_name"], []).append((r["workspace_id"], r["job_name"], bool(r["is_write"])))

def q(name):
    return ".".join(f"`{p}`" for p in name.split("."))

records, skipped = [], []
for t in tables:
    try:
        d = spark.sql(f"DESCRIBE DETAIL {q(t)}").first().asDict()
        if str(d.get("format", "delta")).lower() != "delta":
            skipped.append((t, "not a Delta table"))
            continue
        spark.sql(f"DESCRIBE HISTORY {q(t)} LIMIT 500").createOrReplaceTempView("_hist")
        m = spark.sql(f"""
          SELECT datediff(current_timestamp(), max(CASE WHEN operation = 'OPTIMIZE' THEN timestamp END)) AS days_opt,
                 datediff(current_timestamp(), max(CASE WHEN operation LIKE 'VACUUM%' THEN timestamp END)) AS days_vac,
                 SUM(CASE WHEN timestamp >= current_timestamp() - INTERVAL {DAYS} DAYS AND
                      (operation IN ('CREATE OR REPLACE TABLE AS SELECT', 'REPLACE TABLE AS SELECT')
                       OR (operation = 'WRITE' AND operationParameters['mode'] = 'Overwrite')) THEN 1 ELSE 0 END) AS overwrites,
                 SUM(CASE WHEN timestamp >= current_timestamp() - INTERVAL {DAYS} DAYS THEN 1 ELSE 0 END) AS ops_recent
          FROM _hist""").first().asDict()
    except Exception as e:
        skipped.append((t, str(e)[:120]))
        continue
    users = jobs_by_table.get(t, [])
    writers = {(w, j) for w, j, isw in users if isw}
    readers = {(w, j) for w, j, isw in users if not isw}
    owners = writers or readers
    for rule_id, sev, ev, rec in table_findings(d, m, bool(readers - writers) and bool(writers), DAYS, CFG):
        for w, j in sorted(owners):
            records.append({"workspace_id": int(w), "job_name": j, "task_key": f"table: {t}", "rule_id": rule_id,
                            "severity": sev, "cost_usd": 0.0, "evidence": ev, "recommendation": rec})

print(f"Findings: {len(records)}   Tables skipped: {len(skipped)}")
if skipped:
    display(spark.createDataFrame(skipped, "table_name string, reason string"))

# COMMAND ----------

if records:
    show_findings(records)  # same plain columns as the report in 01
else:
    print("No table-health findings.")

# COMMAND ----------

if not OUT_DIR:
    print("Set the extra_findings_path widget to a Volume folder, for example /Volumes/<catalog>/<schema>/<volume>/optimizer_findings, then run this cell again.")
else:
    os.makedirs(OUT_DIR, exist_ok=True)
    path = f"{OUT_DIR}/table_health.json"
    with open(path, "w") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")
    print(f"Wrote {len(records)} findings to {path}")
    print("Now re-run notebook 01 (and 02 and 03) with the same extra_findings_path so the results appear in the dashboard and Genie space.")
