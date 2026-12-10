from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

PYTHON = "/home/user/airflow-project/airflow_venv/bin/python"
SCRIPT = "/home/user/airflow/scripts/pysql.py"

with DAG(
    dag_id="mysql_spark_etl",
    start_date=datetime(2025, 1, 1),
    schedule=None,        # manual trigger; use "@daily" later
    catchup=False,
    tags=["spark", "mysql"],
) as dag:

    run_etl = BashOperator(
        task_id="run_pysql",
        bash_command=f"{PYTHON} {SCRIPT}",
    )
