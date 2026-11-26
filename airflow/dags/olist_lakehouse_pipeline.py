"""
Airflow DAG for the Olist LakeHouse pipeline.

Tasks run the modular Python entry points in execution order. Bronze, Silver,
and Gold are idempotent because each output is replaced before publication.
"""

from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.bash import BashOperator


logger = logging.getLogger(__name__)


def on_task_failure(context):
    task_instance = context.get("task_instance")
    exception = context.get("exception")
    logger.error(
        "DAG task failed: dag=%s task=%s exception=%s",
        context.get("dag").dag_id if context.get("dag") else "unknown",
        task_instance.task_id if task_instance else "unknown",
        exception,
    )


default_args = {
    "owner": "olist-pfe",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": on_task_failure,
}


with DAG(
    dag_id="olist_lakehouse_pipeline",
    description="Olist medallion pipeline: Bronze, Silver, quality, Gold",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["olist", "lakehouse", "pfe"],
) as dag:
    bronze = BashOperator(
        task_id="bronze_ingestion",
        bash_command=(
            "cd /opt/project && "
            "SPARK_MASTER_URL=local[1] python -m src.bronze.ingest"
        ),
    )

    silver = BashOperator(
        task_id="silver_cleaning",
        bash_command=(
            "cd /opt/project && "
            "SPARK_SILVER_MASTER=local[1] python -m src.silver.clean"
        ),
    )

    quality_gate = BashOperator(
        task_id="great_expectations_validation",
        bash_command=(
            "cd /opt/project && "
            "python -m quality.validate_silver"
        ),
    )

    gold = BashOperator(
        task_id="gold_star_build",
        bash_command=(
            "cd /opt/project && "
            "SPARK_GOLD_MASTER=local[1] python -m src.gold.build_star"
        ),
    )

    bronze >> silver >> quality_gate >> gold
