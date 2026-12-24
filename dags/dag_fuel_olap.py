"""DAG quotidien : Bronze -> Silver/Gold -> MongoDB et Redis."""
from datetime import datetime

try:  # Airflow 3
    from airflow.sdk import DAG, task
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.decorators import task

with DAG(
    dag_id="fuel_prices_france_olap_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["poc", "olap", "carburants"],
) as dag:

    # Imports dans les tâches : le scheduler analyse le DAG sans charger Spark
    @task
    def extract_bronze() -> str:
        from carburants.bronze import extract_to_bronze

        return extract_to_bronze()

    @task
    def transform_silver_gold(bronze_key: str) -> str:
        from carburants.transform import bronze_to_gold

        return bronze_to_gold(bronze_key)

    @task
    def sync_serving_layer(silver_key: str) -> int:
        from carburants.serving import load_silver

        return load_silver(silver_key)

    sync_serving_layer(transform_silver_gold(extract_bronze()))
