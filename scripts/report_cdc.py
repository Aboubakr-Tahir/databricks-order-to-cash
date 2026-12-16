"""Run the isolated reporting job after ingestion has confirmed a complete cutoff."""
import argparse
import re
from datetime import date

from databricks.sdk import WorkspaceClient
from dotenv import dotenv_values, load_dotenv


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    parser.add_argument("cutoff", type=int)
    parser.add_argument("report_date", type=date.fromisoformat)
    args = parser.parse_args()
    if not re.fullmatch(r"cdc_[a-z0-9_]{1,40}", args.batch_id) or args.cutoff < 1:
        parser.error("Use a cdc_ run name and a positive sequence number")

    load_dotenv(".env.cdc-upload")
    generation = dotenv_values(".env.cdc-test")["CDC_GENERATION"]
    client = WorkspaceClient()
    job, = client.jobs.list(name="otc_cdc_reporting")
    run = client.jobs.run_now(job_id=job.job_id, job_parameters={
        "batch_id": args.batch_id,
        "generation": generation,
        "cutoff": str(args.cutoff),
        "report_date": args.report_date.isoformat(),
    })
    print(client.jobs.get_run(run.run_id).run_page_url)


if __name__ == "__main__":
    main()
