"""
Tests for the Olist Airflow DAG structure.
"""

import pytest
from airflow.models import DagBag


@pytest.fixture(scope="module")
def dag_bag():
    return DagBag(dag_folder="airflow/dags", include_examples=False)


def test_olist_dag_is_loaded_without_import_errors(dag_bag):
    assert dag_bag.import_errors == {}
    assert "olist_lakehouse_pipeline" in dag_bag.dags


def test_olist_dag_task_order(dag_bag):
    dag = dag_bag.dags["olist_lakehouse_pipeline"]

    assert dag is not None
    assert dag.task_ids == [
        "bronze_ingestion",
        "silver_cleaning",
        "great_expectations_validation",
        "gold_star_build",
    ]


def test_spark_tasks_do_not_override_configured_master(dag_bag):
    dag = dag_bag.dags["olist_lakehouse_pipeline"]

    for task_id in ("bronze_ingestion", "silver_cleaning", "gold_star_build"):
        assert "local[1]" not in dag.get_task(task_id).bash_command
