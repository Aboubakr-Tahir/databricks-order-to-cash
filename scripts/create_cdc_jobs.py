"""Create the two manual CDC jobs next to the existing incremental pipeline."""
import os

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import JobParameterDefinition, NotebookTask, Task, TaskDependency
from dotenv import load_dotenv


def main():
    load_dotenv()
    client = WorkspaceClient()
    original = client.jobs.get(int(os.environ["DATABRICKS_JOB_ID"])).settings
    home = original.tasks[0].notebook_task.notebook_path.rsplit("/", 1)[0]
    root = f"{home}/otc-cdc/notebooks"
    existing = {job.settings.name: job.job_id for job in client.jobs.list()}

    def create(name, paths, parameters):
        if name in existing:
            print(name, existing[name], "already exists")
            return
        tasks = []
        for path in paths:
            tasks.append(Task(
                task_key=path.split("/")[-1],
                notebook_task=NotebookTask(notebook_path=f"{root}/{path}"),
                depends_on=[TaskDependency(task_key=tasks[-1].task_key)] if tasks else [],
            ))
        result = client.jobs.create(
            name=name, tasks=tasks, max_concurrent_runs=1,
            parameters=[JobParameterDefinition(name=k, default="") for k in parameters],
            environments=original.environments,
        )
        print(name, result.job_id)

    create("otc_cdc_ingestion", ["01_bronze/09_cdc_events"], ["batch_id"])
    create("otc_cdc_reporting", [
        "02_silver/10_cdc_state",
        "02_silver/03_data_quality",
        "02_silver/04_customer_mdm",
        "02_silver/05_business_entities",
        "03_gold/06_dimensions",
        "03_gold/07_fact_tables",
        "03_gold/08_business_kpis",
        "03_gold/11_validate_powerbi_cdc",
    ], ["batch_id", "generation", "cutoff", "report_date", "corrects"])


if __name__ == "__main__":
    main()
