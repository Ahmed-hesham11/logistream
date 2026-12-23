"""Batch layer: Silver -> Gold -> backup -> PostgreSQL. Runs daily at 05:00 Cairo time.

Every run overwrites Silver, Gold and gold_zone_daily.
"""
import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator

SUBMIT = ("docker exec spark-master /spark/bin/spark-submit "
          "--master spark://spark-master:7077 ")
PSQL = "docker exec serving-postgres psql -U logistream -d logistream -v ON_ERROR_STOP=1 "

with DAG("logistream_batch", start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Cairo"),
         schedule="0 5 * * *", catchup=False, max_active_runs=1) as dag:
    silver = BashOperator(task_id="silver", bash_command=SUBMIT + "/opt/spark-apps/silver_job.py")
    gold = BashOperator(task_id="gold", bash_command=SUBMIT + "/opt/spark-apps/gold_job.py")
    backup = BashOperator(task_id="backup_gold_table", bash_command=(
        "set -e; mkdir -p /opt/airflow/logs/backups; "
        "docker exec serving-postgres pg_dump -U logistream -t gold_zone_daily logistream "
        "> /opt/airflow/logs/backups/gold_zone_daily_{{ ts_nodash }}.sql"))
    load = BashOperator(task_id="load_gold_pg", bash_command=(
        SUBMIT + "--packages org.postgresql:postgresql:42.7.3 /opt/spark-apps/load_gold_pg.py"))
    check = BashOperator(task_id="check_rows", bash_command=(
        PSQL + "-tAc 'select count(*) from gold_zone_daily' | grep -qv '^0$'"))

    silver >> gold >> backup >> load >> check
