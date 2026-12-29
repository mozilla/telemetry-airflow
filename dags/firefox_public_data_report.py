"""
Powers the public https://data.firefox.com/ dashboard.

Source code is in the [firefox-public-data-report-etl repository]
(https://github.com/mozilla/firefox-public-data-report-etl).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.sensors.external_task import ExternalTaskSensor

from operators.gcp_container_operator import GKEPodOperator
from utils.constants import ALLOWED_STATES, FAILED_STATES
from utils.gcp import bigquery_etl_query
from utils.tags import Tag

default_args = {
    "owner": "kbammarito@mozilla.com",
    "depends_on_past": False,
    "start_date": datetime(2020, 4, 6),
    "email": [
        "telemetry-alerts@mozilla.com",
        "firefox-hardware-report-feedback@mozilla.com",
        "kbammarito@mozilla.com",
        "akommasani@mozilla.com",
        "bewu@mozilla.com",
    ],
    "email_on_failure": True,
    "email_on_retry": True,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

tags = [Tag.ImpactTier.tier_3]

dag = DAG(
    "firefox_public_data_report",
    default_args=default_args,
    schedule_interval="0 1 * * MON",
    # runs the weeks missed since the latest run (such as while the DAG was paused) one at a
    # time and oldest first because of max_active_runs=1. A timed-out week already has a failed
    # run so catchup doesn't rerun it
    catchup=True,
    # one run at a time, so backfill and catch-up runs write weeks in order and an older week's
    # export can't overwrite the site's newer files. So every sensor has a 24-hour timeout: with
    # Airflow's 7-day default, a sensor waiting on a late upstream would also hold the next week's
    # run. After a timeout, once the upstream is done, clear the sensor marked failed in that
    # week's run, with downstream, to write the week
    max_active_runs=1,
    doc_md=__doc__,
    tags=tags,
)

# hardware_report's execution date will be {now}-7days. It will read last week's main pings,
# therefore we need to wait for yesterday's Main Ping deduplication task to finish
wait_for_main_ping = ExternalTaskSensor(
    task_id="wait_for_copy_deduplicate_main_ping",
    external_dag_id="copy_deduplicate",
    external_task_id="copy_deduplicate_main_ping",
    execution_delta=timedelta(days=-6),
    check_existence=True,
    mode="reschedule",
    timeout=timedelta(hours=24),
    allowed_states=ALLOWED_STATES,
    failed_states=FAILED_STATES,
    pool="DATA_ENG_EXTERNALTASKSENSOR",
    email_on_retry=False,
    dag=dag,
)

# the hardware and legacy user activity queries read the week's Glean metrics pings, so wait for
# Sunday's copy_deduplicate_all, which includes the firefox_desktop metrics copy
wait_for_copy_deduplicate_all = ExternalTaskSensor(
    task_id="wait_for_copy_deduplicate_all",
    external_dag_id="copy_deduplicate",
    external_task_id="copy_deduplicate_all",
    execution_delta=timedelta(days=-6),
    check_existence=True,
    mode="reschedule",
    timeout=timedelta(hours=24),
    allowed_states=ALLOWED_STATES,
    failed_states=FAILED_STATES,
    pool="DATA_ENG_EXTERNALTASKSENSOR",
    email_on_retry=False,
    dag=dag,
)

hardware_report_query = bigquery_etl_query(
    task_id="hardware_report_query",
    destination_table="public_data_report_hardware_aggregates_v1",
    project_id="moz-fx-data-shared-prod",
    dataset_id="telemetry_derived",
    dag=dag,
)

hardware_report_export = GKEPodOperator(
    task_id="hardware_report_export",
    name="hardware_report_export",
    image="us-docker.pkg.dev/moz-fx-data-artifacts-prod/firefox-public-data-report-etl/firefox-public-data-report-etl:latest",
    arguments=[
        "-m",
        "public_data_report.cli",
        "hardware_report",
        "--date_from",
        "{{ ds }}",
        "--input_bq_table",
        "moz-fx-data-shared-prod.telemetry_derived.public_data_report_hardware_aggregates_v1",
        "--output_bq_table",
        "moz-fx-data-shared-prod.telemetry_derived.public_data_report_hardware_v1",
        "--gcs_bucket",
        "moz-fx-data-static-websit-8565-analysis-output",
        "--gcs_path",
        "public-data-report/hardware/",
    ],
    image_pull_policy="Always",
    dag=dag,
)

wait_for_clients_last_seen = ExternalTaskSensor(
    task_id="wait_for_clients_last_seen",
    external_dag_id="bqetl_main_summary",
    external_task_id="telemetry_derived__clients_last_seen__v1",
    execution_delta=timedelta(days=-6, hours=-1),
    check_existence=True,
    mode="reschedule",
    timeout=timedelta(hours=24),
    allowed_states=ALLOWED_STATES,
    failed_states=FAILED_STATES,
    pool="DATA_ENG_EXTERNALTASKSENSOR",
    email_on_retry=False,
    dag=dag,
)

user_activity = bigquery_etl_query(
    task_id="user_activity",
    destination_table="public_data_report_user_activity_v1",
    project_id="moz-fx-data-shared-prod",
    dataset_id="telemetry_derived",
    dag=dag,
)

# Pinned so the existing user_activity/ output keeps coming from a fixed image while
# user_activity_export_v2 writes the new versions to user_activity_v2/
user_activity_usage_behavior_export = GKEPodOperator(
    task_id="user_activity_export",
    name="user_activity_export",
    # https://github.com/mozilla/firefox-public-data-report-etl/commit/2558ce700f3ba386fa91f03f339542fa21817d49
    image="us-docker.pkg.dev/moz-fx-data-artifacts-prod/firefox-public-data-report-etl/firefox-public-data-report-etl@sha256:bb96d55c593169c698b81a900de7daafb35d7fcd9797748a0ca39e30289e942a",
    arguments=[
        "-m",
        "public_data_report.cli",
        "user_activity",
        "--bq_table",
        "moz-fx-data-shared-prod.telemetry_derived.public_data_report_user_activity_v1",
        "--gcs_bucket",
        "moz-fx-data-static-websit-8565-analysis-output",
        "--gcs_path",
        "public-data-report/user_activity",
    ],
    image_pull_policy="Always",
    dag=dag,
)

# Updated version writing to _v2 in parallel for testing
user_activity_usage_behavior_export_v2 = GKEPodOperator(
    task_id="user_activity_export_v2",
    name="user_activity_export_v2",
    image="us-docker.pkg.dev/moz-fx-data-artifacts-prod/firefox-public-data-report-etl/firefox-public-data-report-etl:latest",
    arguments=[
        "-m",
        "public_data_report.cli",
        "user_activity",
        "--bq_table",
        "moz-fx-data-shared-prod.telemetry_derived.public_data_report_user_activity_v1",
        "--gcs_bucket",
        "moz-fx-data-static-websit-8565-analysis-output",
        "--gcs_path",
        "public-data-report/user_activity_v2",
    ],
    image_pull_policy="Always",
    dag=dag,
)

# The Glean user activity query reads MAU for the week's Monday, written by bqetl_analytics_aggregations:
# Desktop in its run for that Monday, and mobile, with partition_offset -1d, in the next day's run. It reads
# top languages for the week's Sunday, from bqetl_glean_usage's baseline_active_users, which also waits on
# baseline_clients_last_seen.
# No ExternalTaskMarker in the upstream DAGs, on purpose: clearing or backfilling an upstream task would then
# rerun this task and rewrite published weeks.
wait_for_analytics_aggregations = ExternalTaskSensor(
    task_id="wait_for_analytics_aggregations",
    external_dag_id="bqetl_analytics_aggregations",
    external_task_id=None,
    execution_date_fn=lambda logical_date, **_: [
        logical_date + timedelta(hours=3, minutes=15),
        logical_date + timedelta(days=1, hours=3, minutes=15),
    ],
    check_existence=True,
    mode="reschedule",
    timeout=timedelta(hours=24).total_seconds(),
    allowed_states=ALLOWED_STATES,
    failed_states=["failed"],
    pool="DATA_ENG_EXTERNALTASKSENSOR",
    email_on_retry=False,
    dag=dag,
)

wait_for_glean_baseline_active_users = ExternalTaskSensor(
    task_id="wait_for_glean_baseline_active_users",
    external_dag_id="bqetl_glean_usage",
    external_task_id="firefox_desktop_derived__baseline_active_users__v1",
    execution_delta=timedelta(days=-6, hours=-1),
    check_existence=True,
    mode="reschedule",
    timeout=timedelta(hours=24).total_seconds(),
    allowed_states=ALLOWED_STATES,
    failed_states=FAILED_STATES,
    pool="DATA_ENG_EXTERNALTASKSENSOR",
    email_on_retry=False,
    dag=dag,
)

user_activity_glean = bigquery_etl_query(
    task_id="user_activity_glean",
    destination_table="public_data_report_user_activity_glean_v1",
    project_id="moz-fx-data-shared-prod",
    dataset_id="telemetry_derived",
    dag=dag,
)

# Reads the view telemetry.public_data_report_user_activity, whose weeks from the boundary
# (2027-02-01, set in view.sql) come from the Glean table, so this task waits only on the
# user_activity_glean task. A view-boundary rollback would make the newest weeks legacy again,
# so the rollback would also add the user_activity task back upstream. Separately, to correct a
# week before 2027-02-01, clear the user_activity task, then clear the user_activity_glean_export
# task once the user_activity task finishes (the export is no longer downstream of the
# user_activity task), or let the next Monday's run pick the week up.
user_activity_glean_export = GKEPodOperator(
    task_id="user_activity_glean_export",
    name="user_activity_glean_export",
    image="us-docker.pkg.dev/moz-fx-data-artifacts-prod/firefox-public-data-report-etl/firefox-public-data-report-etl:latest",
    arguments=[
        "-m",
        "public_data_report.cli",
        "user_activity_glean",
        "--bq_table",
        "moz-fx-data-shared-prod.telemetry.public_data_report_user_activity",
        "--gcs_bucket",
        "moz-fx-data-static-websit-8565-analysis-output",
        "--gcs_path",
        "public-data-report/user_activity_v3",
    ],
    image_pull_policy="Always",
    dag=dag,
)

annotations_export = GKEPodOperator(
    task_id="annotations_export",
    name="annotations_export",
    image="us-docker.pkg.dev/moz-fx-data-artifacts-prod/firefox-public-data-report-etl/firefox-public-data-report-etl:latest",
    arguments=[
        "-m",
        "public_data_report.cli",
        "annotations",
        "--date_to",
        "{{ ds }}",
        "--output_bucket",
        "moz-fx-data-static-websit-8565-analysis-output",
        "--output_prefix",
        "public-data-report/annotations",
    ],
    image_pull_policy="Always",
    dag=dag,
)

# Pinned so the existing datasets/ output keeps coming from a fixed image while
# ensemble_transposer_v2 runs the latest image against datasets_v2/
ensemble_transposer = GKEPodOperator(
    task_id="ensemble_transposer",
    name="ensemble_transposer",
    # https://github.com/mozilla/ensemble-transposer/commit/52c75fb410c0d69c865ae34d5abd94e57ea71118
    image="us-docker.pkg.dev/moz-fx-data-artifacts-prod/ensemble-transposer/ensemble-transposer@sha256:05fb41feeeead8965f3592b7259ae63165d0a152fa2ba23ed57185e4552a4c41",
    env_vars={
        "GCS_BUCKET_NAME": "moz-fx-data-static-websit-8565-ensemble",
        "OUTPUT_PREFIX": "datasets",
        "USER_ACTIVITY_PATH": "user_activity",
    },
    image_pull_policy="Always",
    dag=dag,
)

# Updated version writing to _v2 in parallel for testing
ensemble_transposer_v2 = GKEPodOperator(
    task_id="ensemble_transposer_v2",
    name="ensemble_transposer_v2",
    image="us-docker.pkg.dev/moz-fx-data-artifacts-prod/ensemble-transposer/ensemble-transposer:latest",
    env_vars={
        "GCS_BUCKET_NAME": "moz-fx-data-static-websit-8565-ensemble",
        "OUTPUT_PREFIX": "datasets_v2",
        "USER_ACTIVITY_PATH": "user_activity_v2",
    },
    image_pull_policy="Always",
    dag=dag,
)

# Glean version, reading user_activity_glean_export's output and writing to datasets_v3/
ensemble_transposer_v3 = GKEPodOperator(
    task_id="ensemble_transposer_v3",
    name="ensemble_transposer_v3",
    image="us-docker.pkg.dev/moz-fx-data-artifacts-prod/ensemble-transposer/ensemble-transposer:latest",
    env_vars={
        "GCS_BUCKET_NAME": "moz-fx-data-static-websit-8565-ensemble",
        "OUTPUT_PREFIX": "datasets_v3",
        "USER_ACTIVITY_PATH": "user_activity_v3",
    },
    image_pull_policy="Always",
    dag=dag,
)


(
    wait_for_main_ping
    >> hardware_report_query
    >> hardware_report_export
    >> [ensemble_transposer, ensemble_transposer_v2]
)
(
    wait_for_clients_last_seen
    >> user_activity
    >> user_activity_usage_behavior_export
    >> ensemble_transposer
)
user_activity >> user_activity_usage_behavior_export_v2 >> ensemble_transposer_v2
annotations_export >> [ensemble_transposer, ensemble_transposer_v2]
wait_for_copy_deduplicate_all >> [hardware_report_query, user_activity]
[
    wait_for_analytics_aggregations,
    wait_for_glean_baseline_active_users,
] >> user_activity_glean
user_activity_glean >> user_activity_glean_export
[
    user_activity_glean_export,
    hardware_report_export,
    annotations_export,
] >> ensemble_transposer_v3
