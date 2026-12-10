"""
DAG for running the doc-correctness job and posting its review digest to Slack.

Runs the doc-correctness Cloud Run job (`doc-correctness-prod` in `moz-fx-mozdata-agents-prod`) once a week (Wednesdays) and
posts its review digest to Slack.

The job checks Data Platform docs against current sources and proposes fixes as draft docs PRs, unpublished
Confluence changes and Bugzilla bugs. It lives in
[mozilla/mozdata-agents](https://github.com/mozilla/mozdata-agents/tree/main/agents/doc-correctness)
(`agents/doc-correctness`). Its infrastructure is in aiservices-infra (`mozdata-agents/tf/prod/doc_correctness.tf`).

#### Tasks

* `run_job`: starts the job and waits for it, impersonating `doc-correctness-trigger-prod`, which may run only
  this job. The job's 3 h timeout is set here, per execution.
* `read_slack_digest`: reads the newest row of the day from `doc_correctness.slack_digest`, which the job
  writes as its last step.
* `post_slack_digest`: posts the digest as @Airflow-bot if the row is marked `post`. The job decides that
  (`outputs.slack` and `dry_run` in the job's `config.toml`), so the kill switch stays with the job.

#### Slack channel

The digest and the failure alerts go to the channel in the Airflow Variable `doc_correctness_slack_channel`
(a channel name such as `#doc-correctness`, or an ID), `#tmp-doc-correctness` if it isn't set. A
`slack_digest.channel` in the job's config overrides it for the digest. @Airflow-bot has to be in the channel.

#### Triage

No triage needed: the owners get the failure alerts in Slack. A failed `run_job` can be cleared and rerun; the
job records its steps in BigQuery (`doc_correctness.job_runs`) and catches up on the next run.

#### Owner

ascholtz@mozilla.com
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.slack.hooks.slack import SlackHook

from operators.gcp_container_operator import GKEPodOperator
from utils.slack import TaskFailureSlackNotifier
from utils.tags import Tag

PROJECT = "moz-fx-mozdata-agents-prod"
REGION = "us-central1"
JOB = "doc-correctness-prod"
# The only account Airflow's pods may impersonate for this job (aiservices-infra).
TRIGGER_SERVICE_ACCOUNT = (
    f"doc-correctness-trigger-prod@{PROJECT}.iam.gserviceaccount.com"
)
DIGEST_TABLE = f"{PROJECT}.doc_correctness.slack_digest"
# Admin -> Variables in Airflow; the default until it's set.
SLACK_CHANNEL_VARIABLE = "doc_correctness_slack_channel"
DEFAULT_SLACK_CHANNEL = "#tmp-doc-correctness"
# For the failure notifiers, which template their channel when they run.
SLACK_CHANNEL_TEMPLATE = (
    f"{{{{ var.value.get('{SLACK_CHANNEL_VARIABLE}', '{DEFAULT_SLACK_CHANNEL}') }}}}"
)
SLACK_CONN_ID = "slack_airflow_bot"
GCLOUD_IMAGE = "google/cloud-sdk:552.0.0-slim"

# Runs in the read_slack_digest pod: the newest digest row of the day, as the task's XCom.
READ_DIGEST = f"""
import json, subprocess, urllib.request

token = subprocess.check_output(
    ["gcloud", "auth", "print-access-token", "--impersonate-service-account={TRIGGER_SERVICE_ACCOUNT}"],
    text=True,
).strip()
query = (
    "SELECT channel, text, post, n_items FROM `{DIGEST_TABLE}` "
    "WHERE digest_date = CURRENT_DATE() ORDER BY created_at DESC LIMIT 1"
)
request = urllib.request.Request(
    "https://bigquery.googleapis.com/bigquery/v2/projects/{PROJECT}/queries",
    data=json.dumps({{"query": query, "useLegacySql": False, "timeoutMs": 60000}}).encode(),
    headers={{"Authorization": f"Bearer {{token}}", "Content-Type": "application/json"}},
)
with urllib.request.urlopen(request, timeout=90) as response:
    result = json.load(response)
if not result.get("jobComplete"):
    raise SystemExit("the digest query didn't finish in time")
names = [field["name"] for field in result["schema"]["fields"]]
rows = [dict(zip(names, (cell["v"] for cell in row["f"]))) for row in result.get("rows", [])]
digest = rows[0] if rows else {{}}
digest["post"] = digest.get("post") == "true"
print(f"digest: {{len(rows)}} row(s), post={{digest['post']}}, items={{digest.get('n_items')}}")
with open("/airflow/xcom/return.json", "w") as f:
    json.dump(digest, f)
"""

default_args = {
    "owner": "ascholtz@mozilla.com",
    "email": ["ascholtz@mozilla.com"],
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

tags = [Tag.ImpactTier.tier_3, Tag.Triage.no_triage]

with DAG(
    "doc_correctness",
    doc_md=__doc__,
    tags=tags,
    schedule_interval="0 6 * * 3",
    start_date=datetime(2026, 12, 8),
    catchup=False,
    max_active_runs=1,
    # Off until someone unpauses it in the UI, whatever the instance's default.
    is_paused_upon_creation=True,
    default_args=default_args,
) as dag:
    run_job = GKEPodOperator(
        task_id="run_job",
        name="doc-correctness-run-job",
        image=GCLOUD_IMAGE,
        cmds=["gcloud"],
        arguments=[
            "run",
            "jobs",
            "execute",
            JOB,
            f"--project={PROJECT}",
            f"--region={REGION}",
            f"--impersonate-service-account={TRIGGER_SERVICE_ACCOUNT}",
            "--task-timeout=3h",
            "--wait",
        ],
        # A run takes up to 3 h and writes to docs repos, Confluence and Bugzilla: don't start it twice.
        retries=0,
        execution_timeout=timedelta(hours=3, minutes=30),
        on_failure_callback=TaskFailureSlackNotifier(channel=SLACK_CHANNEL_TEMPLATE),
    )

    read_slack_digest = GKEPodOperator(
        task_id="read_slack_digest",
        name="doc-correctness-read-slack-digest",
        image=GCLOUD_IMAGE,
        cmds=["python3", "-c"],
        arguments=[READ_DIGEST],
        do_xcom_push=True,
        execution_timeout=timedelta(minutes=10),
        on_failure_callback=TaskFailureSlackNotifier(channel=SLACK_CHANNEL_TEMPLATE),
    )

    @task(
        execution_timeout=timedelta(minutes=5),
        on_failure_callback=TaskFailureSlackNotifier(channel=SLACK_CHANNEL_TEMPLATE),
    )
    def post_slack_digest(digest: dict):
        if not digest.get("post"):
            print(
                "Nothing to post: no digest today, or the job didn't mark it to post."
            )
            return
        channel = digest.get("channel") or Variable.get(
            SLACK_CHANNEL_VARIABLE, default_var=DEFAULT_SLACK_CHANNEL
        )
        SlackHook(slack_conn_id=SLACK_CONN_ID).client.chat_postMessage(
            channel=channel,
            text=digest["text"],
            username="Airflow-bot",
            unfurl_links=False,
            unfurl_media=False,
        )

    run_job >> read_slack_digest
    post_slack_digest(read_slack_digest.output)
