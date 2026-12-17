"""Create missing serverless jobs for an existing Databricks Git folder."""
import argparse
import os
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.compute import Environment
from databricks.sdk.service.jobs import JobEnvironment, JobParameterDefinition, NotebookTask, Task, TaskDependency
from dotenv import load_dotenv


def definitions():
    reporting = [
        "02_silver/03_data_quality",
        "02_silver/04_customer_mdm",
        "02_silver/05_business_entities",
        "03_gold/06_dimensions",
        "03_gold/07_fact_tables",
        "03_gold/08_business_kpis",
    ]
    yield "DATABRICKS_JOB_ID", "incremental_pipeline", ["01_bronze/02_incremental_load", *reporting], ["batch_id"]
    notebooks = Path(__file__).resolve().parents[1] / "notebooks"
    if (notebooks / "01_bronze/09_cdc_events.ipynb").exists():
        yield "CDC_JOB_ID", "cdc_ingestion", ["01_bronze/09_cdc_events"], ["batch_id"]
        yield "CDC_REPORT_JOB_ID", "cdc_reporting", [
            "02_silver/10_cdc_state", *reporting, "03_gold/11_validate_powerbi_cdc",
        ], ["batch_id", "generation", "cutoff", "report_date", "corrects"]


def job_spec(root, name, paths, parameters):
    tasks = []
    for path in paths:
        tasks.append(Task(
            task_key=path.split("/")[-1],
            notebook_task=NotebookTask(notebook_path=f"{root}/notebooks/{path}"),
            depends_on=[TaskDependency(task_key=tasks[-1].task_key)] if tasks else [],
        ))
    return dict(
        name=name, tasks=tasks, max_concurrent_runs=1,
        parameters=[JobParameterDefinition(name=k, default="") for k in parameters],
        environments=[JobEnvironment(environment_key="Default", spec=Environment(environment_version="6"))],
    )


def task_layout(tasks):
    # Task labels can differ between a hand-built job and a generated job.
    # Compare the actual notebook graph, including its execution conditions.
    paths = {t.task_key: t.notebook_task.notebook_path if t.notebook_task else None
             for t in tasks}
    if None in paths.values() or len(set(paths.values())) != len(tasks):
        raise ValueError("Expected a distinct notebook per task. Choose another --prefix.")
    return {
        paths[task.task_key]: (
            sorted(paths[dep.task_key] for dep in task.depends_on or []),
            task.run_if.value if task.run_if else "ALL_SUCCESS",
            bool(getattr(task, "disabled", False)),
        )
        for task in tasks
    }


def provision(client, root, prefix, cdc_only=False, cdc_root=None):
    for variable, suffix, paths, params in definitions():
        if cdc_only and variable == "DATABRICKS_JOB_ID":
            continue
        name = f"{prefix}_{suffix}"
        folder = cdc_root if cdc_root and variable.startswith("CDC_") else root
        spec = job_spec(folder, name, paths, params)
        if client is None:
            print(name, "->", *[t.notebook_task.notebook_path for t in spec["tasks"]], sep="\n  ")
            continue
        matches = list(client.jobs.list(name=name))
        if len(matches) > 1:
            raise ValueError(f"Duplicate job name {name}. Choose another --prefix.")
        if matches:
            job_id = matches[0].job_id
            current = client.jobs.get(job_id).settings
            if (task_layout(current.tasks) != task_layout(spec["tasks"])
                    or {p.name for p in current.parameters or []} != set(params)):
                raise ValueError(f"{name} differs from this plan. Choose another --prefix.")
        else:
            job_id = client.jobs.create(**spec).job_id
        print(f"{variable}={job_id}")


def main(cdc_only=False):
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", help="Override both Git folder paths")
    parser.add_argument("--prefix", default="otc")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    root = args.root or os.getenv("DATABRICKS_PROJECT_ROOT")
    cdc_root = args.root or os.getenv("DATABRICKS_CDC_ROOT") or root
    if not all(path and path.startswith("/") for path in (root, cdc_root)):
        parser.error("Set --root or use absolute Databricks Git folder paths in .env.")
    provision(None if args.dry_run else WorkspaceClient(), root.rstrip("/"), args.prefix,
              cdc_only, cdc_root.rstrip("/"))


if __name__ == "__main__":
    main()
