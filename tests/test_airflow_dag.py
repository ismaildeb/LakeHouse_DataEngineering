"""
Tests for the Olist Airflow DAG structure.
"""

from airflow.models import DagBag


def test_olist_dag_is_loaded_without_import_errors():
    dag_bag = DagBag(dag_folder="airflow/dags", include_examples=False)

    assert dag_bag.import_errors == {}
    assert "olist_lakehouse_pipeline" in dag_bag.dags


def test_olist_dag_task_order():
    dag_bag = DagBag(dag_folder="airflow/dags", include_examples=False)
    dag = dag_bag.get_dag("olist_lakehouse_pipeline")

    assert dag is not None
    assert dag.task_ids == [
        "bronze_ingestion",
        "silver_cleaning",
        "great_expectations_validation",
        "gold_star_build",
    ]
