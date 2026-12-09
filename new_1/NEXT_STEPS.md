# Next steps and what Genie can do

Genie here means the Genie agent in your workspace. In the pilot it ran multi-step analysis over the Jobs API and system tables, and offered to save its work as a notebook and to review notebook code.
It did **not** show it can change GitLab, edit bundle YAML in Git, or read Spark event logs. Those are marked below.

**Rule for every prompt:** ask Genie to run read-only first and to stop before changing anything. Review any code it writes before scheduling it.

## Summary

| # | Step | Genie can do it? | You need to provide |
|---|---|---|---|
| 1 | Run notebooks 01 to 03 and review results | Yes, if it can run notebooks. Otherwise run them by hand | Warehouse ID |
| 2 | Paused-but-running jobs (pause status vs trigger type) | Yes. It used the Jobs API in the pilot | Nothing |
| 3 | Table health (optimize, vacuum, file size, CDF, clustering) | Likely. It is plain SQL, but not yet seen | Read access to the tables |
| 4 | Table names from the per-environment config yaml | Likely, if the config files are in the workspace folder | Folder path |
| 5 | Notebook code scan (collect, toPandas, overwrite, UDFs, repartition) | Likely. It offered to review the OpenSearch notebooks | Notebook folder in the workspace |
| 6 | Optional AI explanations of findings | Yes, if a model endpoint is available to you | Endpoint name |
| 7 | Run for every DPL and workspace | Yes. It offered "run for all 106 jobs" | Change `name_filter` |
| 8 | Skew and shuffle analysis | Partly. Needs event logs first, and a human must enable log delivery in the bundle YAML | A YAML change in GitLab |
| 9 | Cluster sizing trial (smaller nodes, lower max workers) | Draft only. The change goes through GitLab | A merge request |
| 10 | Pre-deploy YAML check in GitLab CI | Draft only. A developer adds it to the pipeline | Pipeline access |
| 11 | Weekly schedule for notebook 01 | Better as a bundle job in GitLab than created by hand | A YAML change in GitLab |
| 12 | Save findings and history | Not now, because the POC creates no tables | A schema to write to, later |

## Prompts to paste

### 1. Run and review
> Run notebook 01_workflow_scanner with default widgets. Summarize total cost, failed runs, and the findings by rule. Do not change anything.

### 2. Paused but running
> For jobs matching "ptacts", use the Jobs API to list each job's schedule and pause status. Compare with job_run_timeline trigger types over the last 30 days. List jobs that are paused but had cron-triggered or manual runs, with counts and the last run date.

### 3. Table health
> From system.access.table_lineage, list the tables read or written by jobs matching "ptacts" in the last 30 days. For the top 20 by write activity, run DESCRIBE DETAIL and DESCRIBE HISTORY. Show: number of files, average file size, last OPTIMIZE, last VACUUM, whether delta.enableChangeDataFeed is true, auto-optimize properties, clustering columns, and whether the table is managed. Flag average file size under 32 MB, no OPTIMIZE in 30 days, no VACUUM in 14 days. Read only, no table creation.

### 4. Config table names
> Read the yaml files under notebooks/config/dev in the idh-ptacts folder. List every table name they reference and whether it appears in table_lineage for the in-scope jobs.

### 5. Code scan
> Read the notebooks under notebooks/python and notebooks/sql in the idh-ptacts folder. For each notebook, list uses of collect(), toPandas(), Python UDFs, repartition, cache without unpersist, crossJoin, overwrite writes, and SELECT *. Show file, cell and line. Also summarize the OpenSearch bulk write settings: batch size, parallel writers, retries.

### 6. AI explanations
> Set the ai_endpoint widget in notebook 01 to <endpoint name> and run the AI cell. Show the explanation for the five highest-cost findings.

### 7. Other DPLs and workspaces
> Run notebook 01 with name_filter set to <dpl name or tag>. Summarize cost and findings per job, and show which workspaces appear.

### 8. Skew and shuffle (after log delivery is on)
> Find the Spark event logs for the last 10 runs of <job name> in <volume path>. For each stage, show max task time, median task time, p95, shuffle read bytes per task and spill. Flag stages where max is more than 5 times the median.

## Steps that need a person

- **Event logs (step 8):** add `cluster_log_conf` to the job cluster in the bundle YAML (path in a Volume), merge, and deploy. Logs only exist for runs after that.
- **Sizing trial (step 9):** change one job to `i4i.xlarge` with a lower max worker count in the YAML, deploy, and compare runtime and cost after a week. Do not edit the cluster in the workspace, because the next bundle deploy overwrites it.
- **CI check (step 10):** add a stage in the shared GitLab template that parses the job YAML and fails or warns on oversized clusters, missing tags, and repeated libraries.
- **Weekly run (step 11):** define notebook 01 as a job in the bundle, on a job cluster, weekly.

## Open decisions

1. How to identify the DPL on a deployed job: bundle name, `SubComponent` cluster tag, or job name prefix.
2. Whether other DPLs use SQL warehouse tasks, which would add query-history rules.
3. What the KeepOn tag drives, and whether it applies to job clusters.
4. How the scanner will read GitLab (service account, CI job, or mirrored checkout).
5. Whether each run covers dev only or all workspaces visible in system tables.
6. Whether the editor team group in `databricks.yml` is the right owner for findings.

## Caveat

I have not seen Genie perform steps 3, 4, 5 or 8 in your workspace, so those are expectations, not confirmed. Try step 3 first, since it needs no code changes.
