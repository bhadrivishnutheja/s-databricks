# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Skew and shuffle from Spark event logs
# MAGIC Finds skewed stages (a few tasks much slower than the median) and heavy spill by reading the Spark event logs that job clusters deliver.
# MAGIC Findings use the same columns as notebook 01. **Creates no tables.** It writes one JSON-lines file to the `extra_findings_path` Volume folder.
# MAGIC **Needs event log delivery.** Add `cluster_log_conf` to the job cluster in the bundle YAML (see the end of this notebook). Logs only exist for runs after that.
# MAGIC Steps: run the first two cells, set `extra_findings_path` and `event_log_root` in the widget panel, then run the rest.

# COMMAND ----------

RUN_SCAN = False  # reuse scope and queries from notebook 01 without running the scan

# COMMAND ----------
# MAGIC %run ./01_workflow_scanner

# COMMAND ----------

import os, json
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType

dbutils.widgets.text("event_log_root", "", "Cluster log folder (the cluster_log_conf destination)")
dbutils.widgets.text("max_clusters", "30", "Max recent job clusters to read")
dbutils.widgets.text("min_tasks", "20", "Ignore stages with fewer tasks")
dbutils.widgets.text("skew_ratio", "5", "Flag when slowest task is this many times the median")
dbutils.widgets.text("min_task_seconds", "60", "Ignore skew if the slowest task is shorter than this")
dbutils.widgets.text("spill_gb", "1", "Flag stages that spill at least this many GB")

CFG = {"min_tasks": int(dbutils.widgets.get("min_tasks")), "skew_ratio": float(dbutils.widgets.get("skew_ratio")),
       "min_task_ms": int(float(dbutils.widgets.get("min_task_seconds")) * 1000), "spill_bytes": float(dbutils.widgets.get("spill_gb")) * 1e9}
ROOT = dbutils.widgets.get("event_log_root").strip().rstrip("/")
MAXC = int(dbutils.widgets.get("max_clusters"))
OUT_DIR = dbutils.widgets.get("extra_findings_path").strip().rstrip("/")

def stage_findings(stages, windows, cfg):
    """stages: dicts with stage_id, tasks, p50_ms, max_ms, start_ms, spill_bytes, shuf_p50, shuf_max, cluster_id.
    windows: dicts with workspace_id, job_name, task_key, s_ms, e_ms, cluster_id.
    Returns one record per (job, task, rule), keeping the worst stage."""
    best = {}
    for st in stages:
        w = [x for x in windows if x["cluster_id"] == st["cluster_id"] and x["s_ms"] - 60000 <= st["start_ms"] <= x["e_ms"] + 60000]
        if not w:
            continue
        w = w[0]
        key_base = (w["workspace_id"], w["job_name"], w["task_key"])
        p50 = max(st["p50_ms"] or 0, 1)
        ratio = st["max_ms"] / p50
        if st["tasks"] >= cfg["min_tasks"] and ratio >= cfg["skew_ratio"] and st["max_ms"] >= cfg["min_task_ms"]:
            shuf = ""
            if (st.get("shuf_p50") or 0) > 0 and st["shuf_max"] / st["shuf_p50"] >= cfg["skew_ratio"]:
                shuf = f"; shuffle read per task up to {st['shuf_max'] / 1e6:.0f} MB vs median {st['shuf_p50'] / 1e6:.0f} MB, which points to a hot key"
            ev = (f"Stage {st['stage_id']}: slowest task {st['max_ms'] / 1000:.0f}s vs median {p50 / 1000:.1f}s ({ratio:.0f}x) "
                  f"across {st['tasks']} tasks{shuf}")
            rec = {"workspace_id": int(w["workspace_id"]), "job_name": w["job_name"], "task_key": w["task_key"],
                   "rule_id": "DATA_SKEW", "severity": "High" if ratio >= 10 else "Medium", "cost_usd": 0.0, "evidence": ev,
                   "recommendation": "Check the join and groupBy keys for a hot key or nulls. Turn on AQE skew-join handling, broadcast the small side, filter nulls early, or salt the key.",
                   "_score": ratio}
            k = key_base + ("DATA_SKEW",)
            if k not in best or best[k]["_score"] < ratio:
                best[k] = rec
        if (st["spill_bytes"] or 0) >= cfg["spill_bytes"]:
            ev = f"Stage {st['stage_id']} spilled {st['spill_bytes'] / 1e9:.1f} GB to memory or disk"
            rec = {"workspace_id": int(w["workspace_id"]), "job_name": w["job_name"], "task_key": w["task_key"],
                   "rule_id": "DISK_SPILL", "severity": "Medium", "cost_usd": 0.0, "evidence": ev,
                   "recommendation": "Reduce data per partition: raise shuffle partitions, filter and select columns before the join, or use nodes with more memory per core.",
                   "_score": st["spill_bytes"]}
            k = key_base + ("DISK_SPILL",)
            if k not in best or best[k]["_score"] < st["spill_bytes"]:
                best[k] = rec
    out = []
    for r in best.values():
        r = dict(r); r.pop("_score"); out.append(r)
    return out

# COMMAND ----------

spark.sql(Q["jobs_f"]).createOrReplaceTempView("jobs_f")
spark.sql(Q["task_runs"]).createOrReplaceTempView("task_runs")

win_rows = spark.sql("""
SELECT workspace_id, job_name, task_key, unix_millis(start_time) AS s_ms, unix_millis(end_time) AS e_ms, cluster_id, end_time
FROM (SELECT *, explode(cluster_ids) AS cluster_id FROM task_runs WHERE size(cluster_ids) > 0)
""").collect()
windows = [r.asDict() for r in win_rows]
latest = {}
for x in windows:
    latest[x["cluster_id"]] = max(latest.get(x["cluster_id"], x["end_time"]), x["end_time"])
clusters = [c for c, _ in sorted(latest.items(), key=lambda kv: kv[1], reverse=True)[:MAXC]]
print(f"Scope: {SCOPE_TEXT}")
print(f"Recent job clusters to read: {len(clusters)}")

# COMMAND ----------

sch = StructType([
    StructField("Event", StringType()),
    StructField("Stage ID", LongType()),
    StructField("Task Info", StructType([StructField("Launch Time", LongType()), StructField("Finish Time", LongType())])),
    StructField("Task Metrics", StructType([
        StructField("Memory Bytes Spilled", LongType()), StructField("Disk Bytes Spilled", LongType()),
        StructField("Shuffle Read Metrics", StructType([StructField("Remote Bytes Read", LongType()), StructField("Local Bytes Read", LongType())]))]))])

stages, missing = [], []
if not ROOT:
    print("Set the event_log_root widget to your cluster log folder, then run this cell again.")
else:
    for cid in clusters:
        try:
            dbutils.fs.ls(f"{ROOT}/{cid}/eventlog")
        except Exception:
            missing.append(cid)
            continue
        try:
            ev = spark.read.schema(sch).json(f"{ROOT}/{cid}/eventlog/*/*/eventlog*")
            te = (ev.filter(F.col("Event") == "SparkListenerTaskEnd")
                    .select(F.col("`Stage ID`").alias("stage_id"),
                            (F.col("`Task Info`.`Finish Time`") - F.col("`Task Info`.`Launch Time`")).alias("dur_ms"),
                            F.col("`Task Info`.`Launch Time`").alias("launch"),
                            (F.coalesce(F.col("`Task Metrics`.`Memory Bytes Spilled`"), F.lit(0))
                             + F.coalesce(F.col("`Task Metrics`.`Disk Bytes Spilled`"), F.lit(0))).alias("spill"),
                            (F.coalesce(F.col("`Task Metrics`.`Shuffle Read Metrics`.`Remote Bytes Read`"), F.lit(0))
                             + F.coalesce(F.col("`Task Metrics`.`Shuffle Read Metrics`.`Local Bytes Read`"), F.lit(0))).alias("shuf")))
            agg = te.groupBy("stage_id").agg(
                F.count("*").alias("tasks"), F.expr("percentile_approx(dur_ms, 0.5)").alias("p50_ms"),
                F.max("dur_ms").alias("max_ms"), F.min("launch").alias("start_ms"), F.sum("spill").alias("spill_bytes"),
                F.expr("percentile_approx(shuf, 0.5)").alias("shuf_p50"), F.max("shuf").alias("shuf_max"))
            for r in agg.collect():
                d = r.asDict(); d["cluster_id"] = cid; stages.append(d)
        except Exception as e:
            missing.append(cid)
            print(f"Could not read logs for {cid}: {str(e)[:120]}")
    print(f"Clusters with logs: {len(clusters) - len(missing)} of {len(clusters)}; stages read: {len(stages)}")

records = stage_findings(stages, windows, CFG)
print(f"Findings: {len(records)}")

# COMMAND ----------

if records:
    show_findings(records)  # same plain columns as the report in 01
elif ROOT and len(missing) == len(clusters):
    print("No event logs found for these clusters. Turn on log delivery first (see the last cell).")
else:
    print("No skew or spill findings in the logs that were read.")

# COMMAND ----------

if not OUT_DIR:
    print("Set the extra_findings_path widget to a Volume folder, then run this cell again.")
elif ROOT and len(missing) < len(clusters):
    os.makedirs(OUT_DIR, exist_ok=True)
    path = f"{OUT_DIR}/skew_shuffle.json"
    if records:
        with open(path, "w") as f:
            for rec in records:
                f.write(json.dumps(rec) + "\n")
        print(f"Wrote {len(records)} findings to {path}")
    elif os.path.exists(path):
        os.remove(path)
        print("No findings, so the old file was removed.")
    print("Re-run notebook 01 (and 02 and 03) with the same extra_findings_path to show these in the dashboard and Genie space.")
else:
    print("Nothing written, because no event logs were read.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Turn on event log delivery (bundle YAML)
# MAGIC Add this under the job cluster in each job file, then deploy. Logs are written per cluster id under the destination.
# MAGIC ```
# MAGIC job_clusters:
# MAGIC   - job_cluster_key: Job_cluster
# MAGIC     new_cluster:
# MAGIC       cluster_log_conf:
# MAGIC         volumes:
# MAGIC           destination: /Volumes/<catalog>/<schema>/<volume>/cluster_logs
# MAGIC ```
# MAGIC Use an S3 destination instead if your workspace requires it. Set `event_log_root` to the same folder. Notebook 07 flags job clusters that do not deliver logs.
