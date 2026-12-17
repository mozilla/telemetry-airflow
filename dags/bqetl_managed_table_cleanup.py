"""
Clean up deprecated and deleted managed BigQuery artifacts.

All tasks run daily, independently.

*query_clean* runs `bqetl query clean` for each project that
`bqetl_artifact_deployment` deploys tables to. A table with the `managed` label whose
directory is gone from the merged public and private sql tree is labeled `orphaned_on`
and set to expire in 30 days. If its directory is restored before then (e.g. the
deletion is reverted), the next run removes the expiration and the label. For details,
see `./bqetl query clean --help` in bigquery-etl.

*open_deletion_prs_bigquery_etl* and *open_deletion_prs_private_bigquery_etl* run
`bqetl metadata open-deletion-prs` in their repo as the bigquery-etl-ci-bot GitHub
App. Each opens one PR per first owner that deletes their managed, deprecated tables
and views past their `deletion_date`, requesting reviews from owners found in the
staff directory. A PR closed without a metadata change is reopened on the next run.
For details, see `./bqetl metadata open-deletion-prs --help` in bigquery-etl.

Dry run params (on by default) only print what would change.

*Triage notes*

- query_clean
    - "has no .private-bigquery-etl file": the image's sql dir isn't the merged tree,
      so nothing was changed. Check private-bigquery-etl's CI, which writes that file
      when building the image (see https://github.com/mozilla/private-bigquery-etl/pull/1709)
    - "N tables or datasets failed": those are listed in the log, and the rest were
      changed. Reruns are safe, since tables already set to expire are left alone
    - SQL generation failing stops the task before any table is changed
- open_deletion_prs_*
    - Token or clone failures: check the `GITHUB_APP_CLIENT_ID` Airflow variable and the
      App private key secret, and that the App is still installed on both repos
    - "Could not look up GitHub usernames": the task's service account can't query
      `mozcloud.person_api_staff_members`. No PRs were changed
    - "Could not request a review from ...": logged only, e.g. for users without
      access to the repo. The PR was still opened or updated
    - Failed batches are listed in the log, and the others were handled. Reruns are
      safe, since unchanged PRs are left alone

#### Owner
mwilliams@mozilla.com
"""

import textwrap
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Param
from airflow.providers.cncf.kubernetes.secret import Secret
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

docker_image = "us-docker.pkg.dev/moz-fx-data-artifacts-prod/private-bigquery-etl/private-bigquery-etl:latest"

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

github_app_private_key = Secret(
    deploy_type="env",
    deploy_target="GITHUB_APP_PRIVATE_KEY",
    secret="airflow-gke-restricted-secrets",
    key="bqetl_managed_table_cleanup_secret__github_app_private_key",
)

# not run with bash -x, which would log the token
open_deletion_prs_cmd = textwrap.dedent(
    r"""
    set -euo pipefail
    GH_TOKEN=$(script/github_app_token \
      --repo mozilla/bigquery-etl --repo mozilla/private-bigquery-etl \
      --permission contents=write --permission pull_requests=write)
    export GH_TOKEN
    bot='bigquery-etl-ci-bot[bot]'
    bot_id=$(gh api "/users/$bot" --jq .id)
    git config --global user.name "$bot"
    git config --global user.email "$bot_id+$bot@users.noreply.github.com"
    # auth to allow git clone and push with GH_TOKEN
    gh auth setup-git

    cd /tmp
    # full history, which open-deletion-prs needs to compare PR branches with main
    git clone -q --filter=blob:none "https://github.com/mozilla/$REPO.git"
    # only searched for references, so its current files are enough
    git clone -q --depth=1 "https://github.com/mozilla/$REFERENCE_REPO.git"

    # /app's code, so the image's merged bqetl_project.yaml is read, not a clone's
    bqetl() {
      PYTHONSAFEPATH=1 PYTHONPATH=/app \
        python3 -c "from bigquery_etl.cli import cli; cli(prog_name='bqetl')" "$@"
    }
    args=(--billing-project=moz-fx-data-shared-prod)
    # only an explicit False is a real run
    if [ "$DRY_RUN" = False ]; then args+=(--no-dry-run); fi
    if [ -n "$OWNER" ]; then args+=(--owner="$OWNER"); fi

    cd "$REPO"
    bqetl metadata open-deletion-prs --reference-repo="/tmp/$REFERENCE_REPO" "${args[@]}"
    """
)

# repo: the repo searched for references
deletion_pr_repos = {
    "bigquery-etl": "private-bigquery-etl",
    "private-bigquery-etl": "bigquery-etl",
}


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
        "query_clean_dry_run": Param(
            default=True,
            type="boolean",
            description="Only list the tables that would be expired or restored",
        ),
        "deletion_prs_dry_run": Param(
            default=True,
            type="boolean",
            description="Only list the deletion PRs that would be opened or updated",
        ),
        "deletion_prs_owner": Param(
            default="",
            type="string",
            description="Only handle this first owner's deletion PR, e.g. jdoe@mozilla.com",
        ),
    },
) as dag:
    clean_projects = "\n".join(
        f"script/bqetl query clean --project-id={project} "
        "{{ '--dry-run' if params.query_clean_dry_run else '' }} || failed=1"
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
        image=docker_image,
        # Same sizing as bqetl_artifact_deployment's SQL generation tasks
        # (generation peaked around 4 GB in DENG-6538)
        container_resources=k8s.V1ResourceRequirements(
            requests={"memory": "6Gi", "cpu": "4"},
        ),
        execution_timeout=timedelta(hours=2),
    )

    for repo, reference_repo in deletion_pr_repos.items():
        GKEPodOperator(
            task_id=f"open_deletion_prs_{repo.replace('-', '_')}",
            cmds=["bash", "-c"],
            arguments=[open_deletion_prs_cmd],
            env_vars={
                "REPO": repo,
                "REFERENCE_REPO": reference_repo,
                "GITHUB_APP_CLIENT_ID": "{{ var.value.GITHUB_APP_CLIENT_ID }}",
                "DRY_RUN": "{{ params.deletion_prs_dry_run }}",
                "OWNER": "{{ params.deletion_prs_owner }}",
            },
            secrets=[github_app_private_key],
            image=docker_image,
            execution_timeout=timedelta(hours=1),
        )
