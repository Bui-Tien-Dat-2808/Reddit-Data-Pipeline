from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

from application.services.bronze_storage_service import BronzeStorageService
from application.services.dbt_service import DbtService
from application.services.reddit_ingestion_service import RedditIngestionService
from application.services.spark_processing_service import SparkProcessingService
from application.services.warehouse_load_service import WarehouseLoadService
from domain.use_cases.fetch_reddit_posts import FetchRedditPostsUseCase
from domain.use_cases.load_reddit_posts import LoadRedditPostsUseCase
from domain.use_cases.process_reddit_posts import ProcessRedditPostsUseCase
from domain.use_cases.run_dbt_models import RunDbtModelsUseCase
from domain.use_cases.upload_bronze_data import UploadBronzeDataUseCase
from infrastructure.database.postgres_client import PostgresClient
from infrastructure.reddit_api.praw_client import RedditApiClient
from infrastructure.storage.minio_client import MinioStorageClient
from shared.config.settings import get_settings
from shared.logging.logger import configure_logging

configure_logging()


def _build_dependencies() -> tuple[
    FetchRedditPostsUseCase,
    UploadBronzeDataUseCase,
    ProcessRedditPostsUseCase,
    LoadRedditPostsUseCase,
    RunDbtModelsUseCase,
]:
    settings = get_settings()
    postgres_client = PostgresClient(settings.postgres)
    minio_client = MinioStorageClient(settings.minio)
    reddit_client = RedditApiClient(settings.reddit)

    fetch_use_case = FetchRedditPostsUseCase(
        RedditIngestionService(settings, reddit_client, postgres_client)
    )
    upload_use_case = UploadBronzeDataUseCase(
        BronzeStorageService(settings, minio_client, postgres_client)
    )
    process_use_case = ProcessRedditPostsUseCase(SparkProcessingService(settings))
    load_use_case = LoadRedditPostsUseCase(
        WarehouseLoadService(settings, postgres_client)
    )
    dbt_use_case = RunDbtModelsUseCase(DbtService(settings))
    return (
        fetch_use_case,
        upload_use_case,
        process_use_case,
        load_use_case,
        dbt_use_case,
    )


def fetch_reddit_data(**context: dict) -> None:
    fetch_use_case, _, _, _, _ = _build_dependencies()
    staged_file = fetch_use_case.execute()
    context["ti"].xcom_push(key="staged_file_path", value=str(staged_file))


def upload_to_minio(**context: dict) -> None:
    _, upload_use_case, _, _, _ = _build_dependencies()
    staged_file_path = context["ti"].xcom_pull(
        key="staged_file_path",
        task_ids="fetch_reddit_data",
    )
    upload_use_case.execute(Path(staged_file_path))


def process_silver_data() -> None:
    _, _, process_use_case, _, _ = _build_dependencies()
    process_use_case.execute()


def load_to_postgres() -> None:
    _, _, _, load_use_case, _ = _build_dependencies()
    load_use_case.execute()


def run_dbt_models() -> None:
    _, _, _, _, dbt_use_case = _build_dependencies()
    dbt_use_case.execute()


with DAG(
    dag_id="reddit_data_pipeline",
    description="Production-style Reddit ETL pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="0 */3 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
    },
    tags=["reddit", "etl", "spark", "dbt"],
) as dag:
    fetch_task = PythonOperator(
        task_id="fetch_reddit_data",
        python_callable=fetch_reddit_data,
    )
    upload_task = PythonOperator(
        task_id="upload_to_minio",
        python_callable=upload_to_minio,
    )
    process_task = PythonOperator(
        task_id="process_silver_data",
        python_callable=process_silver_data,
    )
    load_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )
    dbt_task = PythonOperator(
        task_id="run_dbt_models",
        python_callable=run_dbt_models,
    )

    fetch_task >> upload_task >> process_task >> load_task >> dbt_task
