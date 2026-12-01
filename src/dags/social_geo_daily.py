"""Daily snapshot for the last closed UTC calendar day."""

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator


SCRIPTS = "/lessons/scripts"
# A manual run can select an archive date. Optional defaults let the scheduler
# use the same small sandbox interval while the course environment is being tested.
RUN_CONFIG = "{% set run = dag_run.conf or var.json.get('dl7_run_defaults', {}) %}"
COMMON_ENV = {
    "DL7_BASE": "{{ var.value.dl7_base }}",
    "DL7_AREA": RUN_CONFIG + "{{ run.get('area', 'prod') }}",
    "DL7_AS_OF": RUN_CONFIG + "{{ run.get('as_of') or "
                              "(data_interval_end.in_timezone('UTC') - macros.timedelta(days=1)) | ds }}",
}
PREPARE_ARGS = """
args+=(--events "$DL7_EVENTS")
if [[ -n "$DL7_START" ]]; then args+=(--history-start "$DL7_START"); fi
"""


def submit(script, extra_args="", extra_env=None):
    command = (
        'set -euo pipefail\n'
        'submit="${SPARK_HOME:+$SPARK_HOME/bin/}spark-submit"\n'
        'args=(--base "$DL7_BASE" --area "$DL7_AREA" --as-of "$DL7_AS_OF")\n'
        + extra_args + '\n'
        + 'exec "$submit" --master yarn --deploy-mode cluster --conf spark.sql.shuffle.partitions=32 '
        + '--py-files {0}/lake.py {0}/{1}.py "${{args[@]}}"'.format(SCRIPTS, script)
    )
    return BashOperator(
        task_id=script, bash_command=command, env={**COMMON_ENV, **(extra_env or {})},
        append_env=True, do_xcom_push=False,
    )


with DAG(
    dag_id="social_geo_daily",
    start_date=pendulum.datetime(2022, 1, 1, tz="UTC"),
    schedule_interval="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["sprint7", "geo"],
) as dag:
    prepare = submit("prepare_events", PREPARE_ARGS, {
        "DL7_EVENTS": "{{ var.value.get('dl7_events', '/user/master/data/geo/events') }}",
        "DL7_START": RUN_CONFIG + "{{ run.get('history_start', '') }}",
    })
    users = submit("users")
    zones = submit("zones")
    friends = submit("friends", 'args+=(--processed-at "$DL7_CLOCK")', {
        "DL7_CLOCK": "{{ dag_run.start_date.isoformat() }}",
    })
    prepare >> [users, zones, friends]
