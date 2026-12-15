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
    "kpi": dq("""SELECT ROUND(SUM(cost_usd), 0) AS total_cost_usd, SUM(failed_runs) AS failed_runs,
        (SELECT COUNT(*) FROM job_summary WHERE status = 'Fix now') AS jobs_fix_now
        FROM task_enriched""", "job_summary"),
    "jobs": dq(JOBS_SQL, "job_summary"),
    "issues": dq(ISSUES_SQL, "job_summary"),
    "by_issue": dq("""SELECT issue, COUNT(*) AS issue_count FROM issues GROUP BY issue ORDER BY issue_count DESC""", "issues"),
    "top_cost": dq("""SELECT CONCAT(job_name, ' / ', task_key) AS task, ROUND(cost_usd, 0) AS cost_usd
        FROM task_enriched ORDER BY cost_usd DESC LIMIT 15""", "task_enriched"),
    "tasks": dq(TASK_DETAILS_SQL, "task_enriched"),
}
DN = {k: hid("ds_" + k)[:8] for k in DS}

def fields(cols):
    return [{"name": c, "expression": f"`{c}`"} for c in cols]

def counter(key, col, title, x, y):
    return {"widget": {"name": hid("w_" + col)[:8],
        "queries": [{"name": "main_query", "query": {"datasetName": DN[key], "fields": fields([col]), "disaggregated": True}}],
        "spec": {"version": 2, "widgetType": "counter",
                 "encodings": {"value": {"fieldName": col, "displayName": title}},
                 "frame": {"showTitle": True, "title": title}}},
        "position": {"x": x, "y": y, "width": 2, "height": 3}}

def bar(key, xcol, ycol, xt, yt, title, x, y):
    return {"widget": {"name": hid("w_" + title)[:8],
        "queries": [{"name": "main_query", "query": {"datasetName": DN[key], "fields": fields([xcol, ycol]), "disaggregated": True}}],
        "spec": {"version": 3, "widgetType": "bar",
                 "encodings": {"x": {"fieldName": xcol, "scale": {"type": "categorical"}, "displayName": xt},
                               "y": {"fieldName": ycol, "scale": {"type": "quantitative"}, "displayName": yt}},
                 "frame": {"showTitle": True, "title": title}}},
        "position": {"x": x, "y": y, "width": 3, "height": 7}}

def table(key, cols, title, desc, y, height):
    """cols: list of (column, header shown to engineers)."""
    return {"widget": {"name": hid("w_" + title)[:8],
        "queries": [{"name": "main_query", "query": {"datasetName": DN[key], "fields": fields([c for c, _ in cols]), "disaggregated": True}}],
        "spec": {"version": 1, "widgetType": "table",
                 "encodings": {"columns": [{"fieldName": c, "displayName": h} for c, h in cols]},
                 "frame": {"showTitle": True, "title": title, "showDescription": True, "description": desc}}},
        "position": {"x": 0, "y": y, "width": 6, "height": height}}

def text(name, lines, y, height):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": lines}},
            "position": {"x": 0, "y": y, "width": 6, "height": height}}

overview = [
    text("header", [
        f"## Workflow health: {SCOPE_TEXT}, last {DAYS} days\n",
        "**How to read:** find your job in **Jobs**, then read its rows in **What to fix**. Start with **High**. The job-card report with a fix card per job is in notebook 01, section 1.\n\n",
        "Cost is DBU list price times the contract markup: what the job cost, not the saving. More numbers are on the **Details** page."], 0, 3),
    counter("kpi", "total_cost_usd", f"Cost, last {DAYS} days (USD)", 0, 3),
    counter("kpi", "failed_runs", "Failed task runs", 2, 3),
    counter("kpi", "jobs_fix_now", "Jobs to fix now", 4, 3),
    table("jobs", [("job", "Job"), ("cost_usd", "Cost (USD)"), ("status", "Status"), ("main_issues", "Main issues"),
                   ("runs", "Runs"), ("failed_task_runs", "Failed task runs"),
                   ("cost_per_success_usd", "Cost per successful run (USD)"), ("owner", "Owner")],
          "Jobs, most expensive first",
          "Fix now = at least one High issue. Review = Medium. Minor = Low only. OK = nothing found.", 6, 8),
    table("issues", [("priority", "Priority"), ("job", "Job"), ("issue", "Issue"), ("where_found", "Where"),
                     ("what_we_saw", "What we saw"), ("what_to_do", "What to do"), ("task_cost_usd", "Cost of affected tasks (USD)")],
          "What to fix",
          "One row per problem. 'table:' in Where means a table the job writes.", 14, 12),
]
details = [
    bar("by_issue", "issue", "issue_count", "Issue", "Count", "Issues by type", 0, 0),
    bar("top_cost", "task", "cost_usd", "Task", "Cost (USD)", "Top tasks by cost", 3, 0),
    table("tasks", [("job", "Job"), ("task", "Task"), ("runs", "Runs"), ("failed_runs", "Failed"),
                    ("avg_min", "Avg min"), ("p95_min", "p95 min"), ("cost_usd", "Cost (USD)"),
                    ("worker_cpu_pct", "Worker CPU %"), ("worker_mem_pct", "Worker memory %"),
                    ("driver_cpu_pct", "Driver CPU %"), ("workers_seen", "Workers seen"),
                    ("runtime", "Runtime"), ("node_type", "Node type")],
          "Task details", "Per-task numbers behind the issues. Tasks that share a cluster show the same CPU and memory.", 7, 12),
]

dashboard = {"datasets": [{"name": DN[k], "displayName": k,
                           "queryLines": [l + "\n" for l in v.strip().split("\n")]} for k, v in DS.items()],
             "pages": [{"name": "overview", "displayName": "Overview", "layout": overview, "pageType": "PAGE_TYPE_CANVAS"},
                       {"name": "details", "displayName": "Details", "layout": details, "pageType": "PAGE_TYPE_CANVAS"}]}
layout = overview + details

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
