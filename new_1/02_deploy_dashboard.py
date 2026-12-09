# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Deploy AI/BI dashboard
# MAGIC Creates one dashboard from system-table queries. **Creates no tables.** Requires notebook 01 in the same folder.
# MAGIC Set `deploy` to `yes` and enter a SQL warehouse ID. With `deploy` = `no` it only builds and summarizes the definition.
# MAGIC The dashboard is published without embedded credentials, so viewers need read access to the system tables.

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

DS = {
    "kpi": dq("""SELECT COUNT(DISTINCT job_id) AS jobs, SUM(runs) AS task_runs,
        ROUND(SUM(cost_usd), 2) AS total_cost_usd, SUM(failed_runs) AS failed_runs,
        (SELECT COUNT(*) FROM findings) AS finding_count FROM task_enriched""", "findings"),
    "top_cost": dq("""SELECT CONCAT(job_name, ' / ', task_key) AS task, cost_usd
        FROM task_enriched ORDER BY cost_usd DESC LIMIT 15""", "task_enriched"),
    "by_rule": dq("""SELECT rule_id, COUNT(*) AS finding_count, ROUND(SUM(cost_usd), 2) AS cost_usd
        FROM findings GROUP BY rule_id ORDER BY finding_count DESC""", "findings"),
    "findings": dq("""SELECT rule_id, severity, job_name, task_key, cost_usd, evidence, recommendation
        FROM findings ORDER BY CASE severity WHEN 'High' THEN 1 WHEN 'Medium' THEN 2 ELSE 3 END, cost_usd DESC""", "findings"),
    "tasks": dq("""SELECT job_name, task_key, runs, failed_runs, avg_min, p95_min, cost_usd,
        driver_cpu, worker_cpu, worker_mem, max_worker_instances, dbr_version, worker_node_type
        FROM task_enriched ORDER BY cost_usd DESC""", "task_enriched"),
}
DN = {k: hid("ds_" + k)[:8] for k in DS}

def fields(cols):
    return [{"name": c, "expression": f"`{c}`"} for c in cols]

def counter(key, col, title, x):
    return {"widget": {"name": hid("w_" + col)[:8],
        "queries": [{"name": "main_query", "query": {"datasetName": DN[key], "fields": fields([col]), "disaggregated": True}}],
        "spec": {"version": 2, "widgetType": "counter",
                 "encodings": {"value": {"fieldName": col, "displayName": title}},
                 "frame": {"showTitle": True, "title": title}}},
        "position": {"x": x, "y": 2, "width": 2, "height": 3}}

def bar(key, xcol, ycol, xt, yt, title, x):
    return {"widget": {"name": hid("w_" + title)[:8],
        "queries": [{"name": "main_query", "query": {"datasetName": DN[key], "fields": fields([xcol, ycol]), "disaggregated": True}}],
        "spec": {"version": 3, "widgetType": "bar",
                 "encodings": {"x": {"fieldName": xcol, "scale": {"type": "categorical"}, "displayName": xt},
                               "y": {"fieldName": ycol, "scale": {"type": "quantitative"}, "displayName": yt}},
                 "frame": {"showTitle": True, "title": title}}},
        "position": {"x": x, "y": 5, "width": 3, "height": 7}}

def table(key, cols, title, y):
    return {"widget": {"name": hid("w_" + title)[:8],
        "queries": [{"name": "main_query", "query": {"datasetName": DN[key], "fields": fields(cols), "disaggregated": True}}],
        "spec": {"version": 1, "widgetType": "table",
                 "encodings": {"columns": [{"fieldName": c, "displayName": c} for c in cols]},
                 "frame": {"showTitle": True, "title": title}}},
        "position": {"x": 0, "y": y, "width": 6, "height": 9}}

header = {"widget": {"name": "header", "multilineTextboxSpec": {"lines": [
    f"## Workflow optimization (POC) - jobs matching '{NAME}', last {DAYS} days",
    "Cost is DBU list price times the contract markup. Findings come from rules, not from a model."]}},
    "position": {"x": 0, "y": 0, "width": 6, "height": 2}}

layout = [header,
    counter("kpi", "total_cost_usd", "Total cost (USD)", 0),
    counter("kpi", "failed_runs", "Failed task runs", 2),
    counter("kpi", "finding_count", "Findings", 4),
    bar("top_cost", "task", "cost_usd", "Task", "Cost (USD)", "Top tasks by cost", 0),
    bar("by_rule", "rule_id", "finding_count", "Rule", "Findings", "Findings by rule", 3),
    table("findings", ["rule_id", "severity", "job_name", "task_key", "cost_usd", "evidence", "recommendation"], "Findings", 12),
    table("tasks", ["job_name", "task_key", "runs", "failed_runs", "avg_min", "p95_min", "cost_usd",
                    "driver_cpu", "worker_cpu", "worker_mem", "max_worker_instances", "dbr_version", "worker_node_type"],
          "Task summary", 21)]

dashboard = {"datasets": [{"name": DN[k], "displayName": k,
                           "queryLines": [l + "\n" for l in v.strip().split("\n")]} for k, v in DS.items()],
             "pages": [{"name": "overview", "displayName": "Overview", "layout": layout,
                        "pageType": "PAGE_TYPE_CANVAS"}]}

print(f"Dashboard: {len(dashboard['datasets'])} datasets, {len(layout)} widgets")

# COMMAND ----------
if DEPLOY != "yes":
    print("deploy = no: nothing created. Set deploy to yes and enter a warehouse ID to create the dashboard.")
elif not WH:
    print("Enter a SQL warehouse ID in the warehouse_id widget first.")
else:
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    host = spark.conf.get("spark.databricks.workspaceUrl", "")
    try:
        body = {"display_name": f"Workflow Optimization POC {STAMP}", "warehouse_id": WH,
                "serialized_dashboard": json.dumps(dashboard)}
        if PARENT:
            body["parent_path"] = PARENT
        d = w.api_client.do("POST", "/api/2.0/lakeview/dashboards", body=body)
        did = d["dashboard_id"]
        w.api_client.do("POST", f"/api/2.0/lakeview/dashboards/{did}/published",
                        body={"embed_credentials": False, "warehouse_id": WH})
        print(f"Dashboard created and published: https://{host}/dashboardsv3/{did}")
    except Exception as e:
        print("Dashboard creation failed:", e)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Export the dashboard as a `.lvdash.json` file
# MAGIC Writes the definition above to a file you can import in the UI, review, or commit to GitLab and deploy as a bundle dashboard.
# MAGIC Use a workspace folder (`/Workspace/Users/...`) or a Volume path (`/Volumes/...`). Blank = your workspace home folder.
# MAGIC Works with `deploy` = `no`. It needs no warehouse.

# COMMAND ----------

import os

dbutils.widgets.text("export_dir", "", "Folder for the .lvdash.json file (blank = your home)")
EXPORT_DIR = dbutils.widgets.get("export_dir").strip().rstrip("/")
if not EXPORT_DIR:
    me = spark.sql("SELECT current_user()").first()[0]
    EXPORT_DIR = f"/Workspace/Users/{me}"

FILE_NAME = "workflow_optimization_poc.lvdash.json"
export_path = f"{EXPORT_DIR}/{FILE_NAME}"
try:
    os.makedirs(EXPORT_DIR, exist_ok=True)
    with open(export_path, "w") as f:
        json.dump(dashboard, f, indent=2)
    print(f"Wrote {export_path} ({os.path.getsize(export_path):,} bytes)")
except Exception as e:
    print("Could not write the file:", e)
    print("Try a Volume path such as /Volumes/<catalog>/<schema>/<volume>/dashboards")

print("""
To import in the UI: Workspace > Import > choose the file (it must end in .lvdash.json).
Or deploy from a bundle, with the file saved at dashboards/workflow_optimization_poc.lvdash.json:

resources:
  dashboards:
    workflow_optimization_poc:
      display_name: Workflow Optimization POC
      file_path: ./dashboards/workflow_optimization_poc.lvdash.json
      warehouse_id: ${var.warehouse_id}
""")
