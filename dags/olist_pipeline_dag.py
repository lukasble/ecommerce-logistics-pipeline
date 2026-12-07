from datetime import datetime, timedelta
import importlib.util
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator


SCRIPTS_DIR = Path("/opt/airflow/include/scripts")


def _load_script_module(module_name: str, file_path: Path):
    spec = importlib.util.spec_from_file_location(module_name, str(file_path))
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load module {module_name} from {file_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def task_extract_load_bronze() -> None:
    bronze_mod = _load_script_module("extract_load_bronze", SCRIPTS_DIR / "extract_load_bronze.py")
    bronze_mod.main()


def task_transform_silver() -> None:
    transform_mod = _load_script_module("transform_silver_gold", SCRIPTS_DIR / "transform_silver_gold.py")
    transform_mod.run_silver()


def task_transform_gold() -> None:
    transform_mod = _load_script_module("transform_silver_gold", SCRIPTS_DIR / "transform_silver_gold.py")
    transform_mod.run_gold()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="olist_ecommerce_logistics_pipeline",
    default_args=default_args,
    description="End-to-end Olist E-Commerce and Logistics ELT pipeline (Bronze -> Silver -> Gold)",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["olist", "snowflake", "elt", "medallion"],
) as dag:
    extract_load_bronze = PythonOperator(
        task_id="extract_load_bronze",
        python_callable=task_extract_load_bronze,
    )

    transform_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=task_transform_silver,
    )

    transform_gold = PythonOperator(
        task_id="transform_gold",
        python_callable=task_transform_gold,
    )

    extract_load_bronze >> transform_silver >> transform_gold