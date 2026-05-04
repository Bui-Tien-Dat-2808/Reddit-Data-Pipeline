import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class RedditSettings:
    client_id: str
    client_secret: str
    user_agent: str
    subreddit: str
    fetch_limit: int


@dataclass(frozen=True)
class MinioSettings:
    endpoint_url: str
    s3_endpoint: str
    access_key: str
    secret_key: str
    region: str
    bucket_name: str
    bronze_prefix: str
    silver_prefix: str

    @property
    def bronze_s3a_uri(self) -> str:
        return f"s3a://{self.bucket_name}/{self.bronze_prefix}"

    @property
    def silver_s3a_uri(self) -> str:
        return f"s3a://{self.bucket_name}/{self.silver_prefix}"


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    database: str
    user: str
    password: str
    schema: str
    fact_table: str
    staging_table: str

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"

    @property
    def fact_table_name(self) -> str:
        return f"{self.schema}.{self.fact_table}"

    @property
    def staging_table_name(self) -> str:
        return f"{self.schema}.{self.staging_table}"


@dataclass(frozen=True)
class DbtSettings:
    project_dir: Path


@dataclass(frozen=True)
class Settings:
    pipeline_name: str
    reddit: RedditSettings
    minio: MinioSettings
    postgres: PostgresSettings
    dbt: DbtSettings
    local_raw_dir: Path


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings(
        pipeline_name=os.getenv("PIPELINE_NAME", "reddit_data_pipeline"),
        reddit=RedditSettings(
            client_id=os.getenv("REDDIT_CLIENT_ID", ""),
            client_secret=os.getenv("REDDIT_CLIENT_SECRET", ""),
            user_agent=os.getenv("REDDIT_USER_AGENT", "reddit-pipeline/1.0"),
            subreddit=os.getenv("REDDIT_SUBREDDIT", "dataengineering"),
            fetch_limit=int(os.getenv("REDDIT_FETCH_LIMIT", "500")),
        ),
        minio=MinioSettings(
            endpoint_url=os.getenv("MINIO_ENDPOINT_URL", "http://minio:9000"),
            s3_endpoint=os.getenv("MINIO_S3_ENDPOINT", "http://minio:9000"),
            access_key=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            secret_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
            region=os.getenv("MINIO_REGION", "us-east-1"),
            bucket_name=os.getenv("MINIO_BUCKET_NAME", "reddit-data-lake"),
            bronze_prefix=os.getenv("MINIO_BRONZE_PREFIX", "bronze/reddit_posts"),
            silver_prefix=os.getenv("MINIO_SILVER_PREFIX", "silver/reddit_posts"),
        ),
        postgres=PostgresSettings(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            database=os.getenv("POSTGRES_DB", "reddit_dw"),
            user=os.getenv("POSTGRES_USER", "reddit"),
            password=os.getenv("POSTGRES_PASSWORD", "reddit"),
            schema=os.getenv("POSTGRES_SCHEMA", "raw"),
            fact_table=os.getenv("POSTGRES_FACT_TABLE", "fact_reddit_posts"),
            staging_table=os.getenv(
                "POSTGRES_STAGING_TABLE",
                "fact_reddit_posts_staging",
            ),
        ),
        dbt=DbtSettings(project_dir=PROJECT_ROOT / "dbt"),
        local_raw_dir=PROJECT_ROOT / os.getenv("LOCAL_RAW_DIR", "data/raw"),
    )
