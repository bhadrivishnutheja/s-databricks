# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Deploy Genie space
# MAGIC Creates one Genie space over the system tables, with instructions and example SQL. **Creates no tables.**
# MAGIC Requires notebook 01 in the same folder. Set `deploy` to `yes` and enter a SQL warehouse ID.
# MAGIC With `deploy` = `no` it only builds and summarizes the definition.

# COMMAND ----------
RUN_SCAN = False  # reuse the queries from notebook 01 without running the scan

# COMMAND ----------
# MAGIC %run ./01_workflow_scanner

# COMMAND ----------
import datetime

dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID (dashboard and Genie)")
dbutils.widgets.dropdown("deploy", "no", ["no", "yes"], "Create dashboard and Genie space")
dbutils.widgets.text("parent_path", "", "Optional workspace folder (must already exist)")
WH = dbutils.widgets.get("warehouse_id").strip()
DEPLOY = dbutils.widgets.get("deploy")
PARENT = dbutils.widgets.get("parent_path").strip()
STAMP = datetime.datetime.now().strftime("%Y%m%d-%H%M")

# Genie space (serialized_space version 2). Lists are sorted by id, tables by identifier.
TABLES = {
    "system.lakeflow.jobs": "Job definitions. History table: keep the latest row per workspace_id and job_id by change_time, and ignore rows where delete_time is set.",
    "system.lakeflow.job_tasks": "Tasks of each job. History table: latest row per workspace_id, job_id and task_key.",
    "system.lakeflow.job_run_timeline": "Job runs, split into hourly slices. Group by run_id and take min start and max end.",
    "system.lakeflow.job_task_run_timeline": "Task runs, split into hourly slices. Group by run_id. result_state is only set on the final slice.",
    "system.compute.clusters": "Cluster configuration history. Latest row per workspace_id and cluster_id by change_time.",
    "system.compute.node_timeline": "Per-minute node CPU and memory. driver = true marks the driver node.",
    "system.billing.usage": "Usage in DBUs. usage_metadata.job_id and job_run_id link usage to jobs.",
    "system.billing.list_prices": "List price per SKU. Cost = usage_quantity * pricing.default, times the contract markup.",
}
TEXT = [
    f"This space analyzes Databricks workflow cost, reliability and compute efficiency for: {SCOPE_TEXT}.",
    "System tables that keep history (jobs, job_tasks, clusters) need the latest row per key. Timeline tables are split into hourly slices, so aggregate by run_id.",
    f"Cost means DBU list price times {MARKUP}. It excludes cloud infrastructure cost. Job-run cost is split across tasks by task duration.",
    "Prefer the example queries when they answer the question. Say which tables and columns were used. Do not invent values.",
    "Answer for engineers in plain words. For each problem give the job, the issue name, where it was found, what we saw and what to do. "
    "Use the issue names from the issues query, never rule ids such as LOW_CPU_HIGH_AUTOSCALE. Round cost to whole dollars.",
    "Cost is what the job or task cost, not the saving. Say so when you show cost next to an issue."]
QS = [
    ("Which jobs should we fix first?", JOBS_SQL + " LIMIT 10", "job_summary"),
    ("What are the high-priority problems and how do we fix them?",
     "SELECT job, issue, where_found, what_we_saw, what_to_do FROM issues WHERE priority = 'High' ORDER BY task_cost_usd DESC NULLS LAST", "issues"),
    ("Show every problem in plain words", ISSUES_SQL, "issues"),
    ("Which table problems were found?",
     "SELECT priority, job, issue, where_found, what_to_do FROM issues WHERE area = 'Tables' ORDER BY priority_rank, job", "issues"),
    ("Which tasks cost the most?", "SELECT job_name AS job, task_key AS task, ROUND(cost_usd, 0) AS cost_usd, runs FROM task_enriched ORDER BY cost_usd DESC LIMIT 15", "task_enriched"),
    ("Which tasks fail the most?", "SELECT job_name AS job, task_key AS task, runs, failed_runs FROM task_enriched WHERE failed_runs > 0 ORDER BY failed_runs DESC", "task_enriched"),
]

def idl(items, key):
    return sorted(items, key=lambda d: d["id"])

space = {"version": 2,
    "config": {"sample_questions": idl([{"id": hid("q" + q), "question": [q]} for q, _, _ in QS], "id")},
    "data_sources": {"tables": sorted([{"identifier": t, "description": [d]} for t, d in TABLES.items()], key=lambda d: d["identifier"])},
    "instructions": {
        "text_instructions": idl([{"id": hid("t" + "".join(TEXT)), "content": TEXT}], "id"),
        "example_question_sqls": idl([{"id": hid("e" + q), "question": [q], "sql": [dq(sql, upto)]} for q, sql, upto in QS], "id")}}

print(f"Genie space: {len(space['data_sources']['tables'])} tables, {len(QS)} example queries")

# COMMAND ----------
if DEPLOY != "yes":
    print("deploy = no: nothing created. Set deploy to yes and enter a warehouse ID to create the Genie space.")
elif not WH:
    print("Enter a SQL warehouse ID in the warehouse_id widget first.")
else:
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    host = spark.conf.get("spark.databricks.workspaceUrl", "")
    try:
        body = {"warehouse_id": WH, "title": f"Workflow Optimization POC {STAMP}",
                "description": f"Cost, reliability and compute efficiency: {SCOPE_TEXT}",
                "serialized_space": json.dumps(space)}
        if PARENT:
            body["parent_path"] = PARENT
        g = w.api_client.do("POST", "/api/2.0/genie/spaces", body=body)
        print(f"Genie space created: https://{host}/genie/rooms/{g['space_id']}")
    except Exception as e:
        print("Genie space creation failed:", e)
