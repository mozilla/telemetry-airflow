import datetime

from airflow import DAG
from airflow.decorators import task
from airflow.providers.cncf.kubernetes.operators.pod import OnFinishAction
from airflow.providers.cncf.kubernetes.secret import Secret
from airflow.providers.google.cloud.sensors.bigquery import (
    BigQueryTableExistenceSensor,
    BigQueryTablePartitionExistenceSensor,
)
from airflow.providers.http.operators.http import HttpOperator
from airflow.sensors.external_task import ExternalTaskMarker, ExternalTaskSensor
from airflow.utils.task_group import TaskGroup
from fivetran_provider_async.operators import FivetranOperator

from operators.gcp_container_operator import GKEPodOperator
from operators.ingestion_latency_sensor import IngestionLatencySensor
from utils.constants import ALLOWED_STATES, FAILED_STATES
from utils.gcp import bigquery_etl_query
from utils.slack import TaskRetrySlackNotifier

default_args = {
    "owner": "srose@mozilla.com",
    "email": [],
    "start_date": datetime.datetime(2026, 12, 14),
    "end_date": None,
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=1),
    "email_on_retry": False,
    "email_on_failure": False,
}

tags = ["impact/tier_3", "repo/telemetry-airflow", "triage/no_triage"]
tags_md = "\n".join("* " + tag for tag in tags)

docs = f"""
### airflow_integration_tests

Exercises the common/critical operators and sensors our DAGs use, in as side-effect-free a way as possible,
mimicking how `utils/gcp.py` and the `bigquery-etl` generated DAGs set them up.

Intended to be triggered manually to smoke test Airflow/provider upgrades in dev/stage/prod.

Tasks with `fail_on_odd_try` or `timeout_on_odd_try` in the name are intended to fail on odd try numbers and succeed on retry.

#### Owner

{default_args["owner"]}

#### Tags

{tags_md}
"""

# `alpine` is a standard minimal image to use, but `alpine:3.24.1` in particular was chosen because
# `apache-airflow-providers-cncf-kubernetes` 10.19.0 happens to also use that for its XCom sidecars.
test_image = "alpine:3.24.1"

test_secret = Secret(
    secret="airflow-gke-secrets",
    key="test_secret",
    deploy_type="env",
    deploy_target="TEST_SECRET",
)

# Shell condition that's only true on even try numbers.
is_even_try = "[ $(( {{ ti.try_number }} % 2 )) -eq 0 ]"

with DAG(
    "airflow_integration_tests",
    default_args=default_args,
    schedule_interval=None,
    doc_md=docs,
    tags=tags,
    catchup=False,
) as dag:
    test_gke_pod = GKEPodOperator(
        task_id="test_gke_pod",
        image=test_image,
        cmds=["sh", "-c"],
        arguments=["sleep 60"],
        reattach_on_restart=True,
        doc_md=(
            "Expected behavior:\n"
            "* Succeeds after running for one minute.\n"
            "* Every try always starts a new pod, including when clearing a previously run task.\n"
            "* The test_external_task_sensor_reschedule and test_external_task_sensor_deferrable sensors wait for this task to succeed.\n"
            "* Clearing this task with the default downstream and recursive options should also clear four additional tasks:\n"
            "  * test_gke_pod_external.test_external_task_sensor_deferrable\n"
            "  * test_gke_pod_external.test_external_task_sensor_reschedule\n"
            "  * test_external_task_sensor_deferrable\n"
            "  * test_external_task_sensor_reschedule\n"
        ),
    )

    # These external task sensors aren't technically waiting on external DAG tasks, but this works for testing.
    # External task sensors are all currently configured in reschedule mode.
    test_external_task_sensor_reschedule = ExternalTaskSensor(
        task_id="test_external_task_sensor_reschedule",
        external_dag_id="airflow_integration_tests",
        external_task_id="test_gke_pod",
        check_existence=True,
        mode="reschedule",
        poke_interval=datetime.timedelta(minutes=1),
        timeout=datetime.timedelta(minutes=5),
        allowed_states=ALLOWED_STATES,
        failed_states=FAILED_STATES,
        pool="DATA_ENG_EXTERNALTASKSENSOR",
    )
    # We'd ultimately like to configure external task sensors in deferrable mode
    # (https://mozilla-hub.atlassian.net/browse/DENG-10985).
    test_external_task_sensor_deferrable = ExternalTaskSensor(
        task_id="test_external_task_sensor_deferrable",
        external_dag_id="airflow_integration_tests",
        external_task_id="test_gke_pod",
        check_existence=True,
        deferrable=True,
        # Prior to Airflow 3.3.1 deferrable external task sensors use `poll_interval` rather than `poke_interval`
        # (https://github.com/apache/airflow/issues/68990).
        poll_interval=60,
        # Prior to Airflow 3.2.1 deferrable external task sensors use `execution_timeout` rather than `timeout`
        # (https://github.com/apache/airflow/issues/62516).
        execution_timeout=datetime.timedelta(minutes=5),
        # Prior to Airflow 3 deferrable external task sensors retry if they time out
        # (https://github.com/apache/airflow/issues/36734).
        retries=0,
        allowed_states=ALLOWED_STATES,
        # Prior to Airflow 3.0.2 deferrable external task sensors unfortunately ignore `failed_states`
        # (https://github.com/apache/airflow/issues/41140).
        failed_states=FAILED_STATES,
        pool="DATA_ENG_EXTERNALTASKSENSOR",
    )

    with TaskGroup("test_gke_pod_external") as test_gke_pod_external:
        ExternalTaskMarker(
            task_id="test_external_task_sensor_reschedule",
            external_dag_id="airflow_integration_tests",
            external_task_id="test_external_task_sensor_reschedule",
            execution_date="{{ execution_date.isoformat() }}",
        )
        ExternalTaskMarker(
            task_id="test_external_task_sensor_deferrable",
            external_dag_id="airflow_integration_tests",
            external_task_id="test_external_task_sensor_deferrable",
            execution_date="{{ execution_date.isoformat() }}",
        )
        test_gke_pod_external.set_upstream(test_gke_pod)

    test_gke_pod_fail_on_odd_try = GKEPodOperator(
        task_id="test_gke_pod_fail_on_odd_try",
        image=test_image,
        cmds=["sh", "-c"],
        arguments=[is_even_try + " || exit 1"],
        reattach_on_restart=True,
        email_on_retry=True,
        email=["telemetry-alerts@mozilla.com"],
        on_retry_callback=TaskRetrySlackNotifier("#dataops-alerts"),
        doc_md=(
            "Expected behavior:\n"
            "* Fails on odd tries and succeeds on even tries.\n"
            "* Every try always starts a new pod.\n"
            "* Retry notifications are emailed to [telemetry-alerts@mozilla.com](https://groups.google.com/a/mozilla.com/g/telemetry-alerts)\n"
            "  and posted in the [#dataops-alerts](https://mozilla.enterprise.slack.com/archives/CF32SJCDS) Slack channel.\n"
            "* Pods for failed tries are kept.\n"
            "* Pods for succeeded tries are deleted."
        ),
    )

    test_gke_pod_no_reattach_fail_on_odd_try = GKEPodOperator(
        task_id="test_gke_pod_no_reattach_fail_on_odd_try",
        image=test_image,
        cmds=["sh", "-c"],
        arguments=[is_even_try + " || exit 1"],
        reattach_on_restart=False,
        doc_md=(
            "Expected behavior:\n"
            "* Fails on odd tries and succeeds on even tries.\n"
            "* Every try always starts a new pod.\n"
            "* Pods for failed tries are kept.\n"
            "* Pods for succeeded tries are deleted."
        ),
    )

    test_gke_pod_timeout_on_odd_try = GKEPodOperator(
        task_id="test_gke_pod_timeout_on_odd_try",
        image=test_image,
        cmds=["sh", "-c"],
        arguments=[is_even_try + " || sleep 360"],
        reattach_on_restart=True,
        execution_timeout=datetime.timedelta(minutes=5),
        doc_md=(
            "Expected behavior:\n"
            "* Times out on odd tries and succeeds on even tries.\n"
            "* Every try always starts a new pod.\n"
            "* When the task times out the still-running pod is deleted.\n"
            "* Pods for succeeded tries are deleted."
        ),
    )

    test_gke_pod_fail_on_odd_try_on_finish_delete_pod = GKEPodOperator(
        task_id="test_gke_pod_fail_on_odd_try_on_finish_delete_pod",
        image=test_image,
        cmds=["sh", "-c"],
        arguments=[is_even_try + " || exit 1"],
        reattach_on_restart=True,
        on_finish_action=OnFinishAction.DELETE_POD.value,
        doc_md=(
            "Expected behavior:\n"
            "* Fails on odd tries and succeeds on even tries.\n"
            "* Every try always starts a new pod.\n"
            "* Pods for all tries are deleted."
        ),
    )

    test_gke_pod_secret = GKEPodOperator(
        task_id="test_gke_pod_secret",
        image=test_image,
        cmds=["sh", "-c"],
        arguments=['[ "$TEST_SECRET" = "for tests" ]'],
        reattach_on_restart=True,
        secrets=[test_secret],
    )

    test_gke_pod_xcom_push = GKEPodOperator(
        task_id="test_gke_pod_xcom_push",
        image=test_image,
        cmds=["sh", "-c"],
        arguments=[
            """mkdir -p /airflow/xcom && echo '{"value": "xcom"}' > /airflow/xcom/return.json"""
        ],
        do_xcom_push=True,
    )

    test_gke_pod_xcom_pull = GKEPodOperator(
        task_id="test_gke_pod_xcom_pull",
        image=test_image,
        cmds=["sh", "-c"],
        arguments=[
            """[ "{{ ti.xcom_pull('test_gke_pod_xcom_push')['value'] }}" = "xcom" ]"""
        ],
        reattach_on_restart=True,
    )
    test_gke_pod_xcom_pull.set_upstream(test_gke_pod_xcom_push)

    test_bigquery_etl_query = bigquery_etl_query(
        task_id="test_bigquery_etl_query",
        destination_table=None,
        dataset_id="monitoring_derived",
        project_id="moz-fx-data-shared-prod",
        sql_file_path="sql/moz-fx-data-shared-prod/monitoring_derived/airflow_dag_v1/query.sql",
        partition_parameter=None,
        destination_partition=None,
        arguments=["--dry_run"],
    )

    test_bigquery_table_existence_sensor = BigQueryTableExistenceSensor(
        task_id="test_bigquery_table_existence_sensor",
        project_id="moz-fx-data-shared-prod",
        dataset_id="firefox_desktop_live",
        table_id="metrics_v1",
        gcp_conn_id="google_cloud_shared_prod",
        deferrable=True,
        poke_interval=datetime.timedelta(minutes=1),
        timeout=datetime.timedelta(minutes=5),
    )

    test_bigquery_table_partition_existence_sensor = (
        BigQueryTablePartitionExistenceSensor(
            task_id="test_bigquery_table_partition_existence_sensor",
            project_id="moz-fx-data-shared-prod",
            dataset_id="firefox_desktop_live",
            table_id="metrics_v1",
            partition_id="{{ ds_nodash }}",
            gcp_conn_id="google_cloud_shared_prod",
            deferrable=True,
            poke_interval=datetime.timedelta(minutes=5),
            timeout=datetime.timedelta(minutes=30),
        )
    )

    test_ingestion_latency_sensor = IngestionLatencySensor(
        task_id="test_ingestion_latency_sensor",
        pubsub_subscriptions=[
            "moz-fx-data-beam-prod-11f7/structured-raw.decoder",
            "moz-fx-ingestion-sink-prod/structured-decoded.bq-sink-payload",
            "moz-fx-ingestion-sink-prod/structured-decoded-pending.bq-sink-loader",
        ],
        gcp_conn_id="google_cloud_shared_prod",
        mode="reschedule",
        poke_interval=datetime.timedelta(minutes=5),
        timeout=datetime.timedelta(minutes=30),
    )

    # This actually triggers a Fivetran logs sync, but testing the `FivetranOperator` is important,
    # and an extra incremental Fivetran logs sync is a small price to pay (normally Fivetran logs
    # syncs are triggered by the daily `bqetl_fivetran_costs` DAG).
    test_fivetran = FivetranOperator(
        task_id="test_fivetran",
        connector_id="{{ var.value.fivetran_log_prod_connector_id }}",
        deferrable=False,
        task_concurrency=1,
    )

    test_http = HttpOperator(
        task_id="test_http",
        http_conn_id="http_default",  # https://www.httpbin.org/
        endpoint="post",
        method="POST",
        data={"test": "airflow_integration_tests"},
        log_response=True,
    )

    @task(task_id="test_mapped_task")
    def test_mapped_task(value):
        assert value in (1, 2)

    test_mapped_tasks = test_mapped_task.expand(value=[1, 2])
