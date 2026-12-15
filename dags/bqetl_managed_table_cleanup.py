"""
Clean up deleted managed BigQuery tables.

Runs `bqetl query clean` for each project that `bqetl_artifact_deployment` deploys
tables to. A table with the `managed` label whose directory is gone from the merged
public and private sql tree is labeled `orphaned_on` and set to expire in 30 days.
If its directory is restored before then (e.g. the deletion is reverted), the next
run removes the expiration and the label. For details, see
`./bqetl query clean --help` in bigquery-etl.

The `dry_run` param (on by default) only lists the tables that would be expired or restored.

*Triage notes*

- "has no .private-bigquery-etl file": the image's sql dir isn't the merged tree,
  so nothing was changed. Check private-bigquery-etl's CI, which writes that file
  when building the image (see https://github.com/mozilla/private-bigquery-etl/pull/1709)
- "N tables or datasets failed": those are listed in the log, and the rest were
  changed. Reruns are safe, since tables already set to expire are left alone
- SQL generation failing stops the task before any table is changed

#### Owner
mwilliams@mozilla.com
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Param
from kubernetes.client import models as k8s

from operators.gcp_container_operator import GKEPodOperator
from utils.tags import Tag

default_args = {
    "owner": "mwilliams@mozilla.com",
    "email": [
        "mwilliams@mozilla.com",
        "telemetry-alerts@mozilla.com",
    ],
    "depends_on_past": False,
    "start_date": datetime(2026, 12, 10),
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=30),
}

tags = [Tag.ImpactTier.tier_2, Tag.Repo.bqetl]

# The projects `bqetl_artifact_deployment` deploys tables to. mozdata is left out:
# it has no table directories of its own, so query clean refuses to run there.
projects = [
    "moz-fx-data-shared-prod",
    "moz-fx-data-experiments",
    "moz-fx-data-marketing-prod",
    "moz-fx-glam-prod",
    "moz-fx-data-bq-people",
]

# The image's generated SQL dates from its build, but schema deploys can create
# generated tables after that (e.g. for a new Glean app), so regenerate first or
# they'd look orphaned. Tables merged during a run are covered by query clean's
# minimum table age.
generate_sql_cmd = (
    "script/bqetl generate all --ignore derived_view_schemas --use-cloud-function=false"
)

with DAG(
    "bqetl_managed_table_cleanup",
    default_args=default_args,
    # after the overnight ETL, before the US workday's merges and deploys
    schedule_interval="0 8 * * *",
    max_active_runs=1,
    catchup=False,
    doc_md=__doc__,
    tags=tags,
    params={
        "dry_run": Param(
            default=True,
            type="boolean",
            description="Only list the tables that would be expired or restored",
        ),
    },
) as dag:
    clean_projects = "\n".join(
        f"script/bqetl query clean --project-id={project} "
        "{{ '--dry-run' if params.dry_run else '' }} || failed=1"
        for project in projects
    )
    GKEPodOperator(
        task_id="query_clean",
        cmds=["bash", "-x", "-c"],
        arguments=[
            f"{generate_sql_cmd} || exit 1\n"
            # a failed project doesn't stop the others, but fails the task
            "failed=0\n"
            f"{clean_projects}\n"
            "exit $failed"
        ],
        image="us-docker.pkg.dev/moz-fx-data-artifacts-prod/private-bigquery-etl/private-bigquery-etl:latest",
        # Same sizing as bqetl_artifact_deployment's SQL generation tasks
        # (generation peaked around 4 GB in DENG-6538)
        container_resources=k8s.V1ResourceRequirements(
            requests={"memory": "6Gi", "cpu": "4"},
        ),
        execution_timeout=timedelta(hours=2),
    )
