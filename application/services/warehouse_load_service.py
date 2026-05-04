from pyspark.sql import SparkSession

from infrastructure.database.postgres_client import PostgresClient
from shared.config.settings import Settings
from shared.logging.logger import get_logger


class WarehouseLoadService:
    """Loads silver Parquet data into PostgreSQL via Spark JDBC."""

    def __init__(self, settings: Settings, postgres_client: PostgresClient) -> None:
        self._settings = settings
        self._postgres_client = postgres_client
        self._logger = get_logger(__name__)

    def load_silver_to_postgres(self) -> None:
        self._logger.info("Preparing PostgreSQL warehouse objects")
        self._postgres_client.ensure_warehouse_schema()

        self._logger.info("Loading silver Parquet data into PostgreSQL")
        spark = self._build_spark_session()
        try:
            silver_df = spark.read.parquet(self._settings.minio.silver_s3a_uri)
            (
                silver_df.write.mode("overwrite")
                .format("jdbc")
                .option("url", self._settings.postgres.jdbc_url)
                .option("dbtable", self._settings.postgres.staging_table_name)
                .option("user", self._settings.postgres.user)
                .option("password", self._settings.postgres.password)
                .option("driver", "org.postgresql.Driver")
                .save()
            )
            self._postgres_client.merge_staging_into_fact()
        finally:
            spark.stop()

    def _build_spark_session(self) -> SparkSession:
        return (
            SparkSession.builder.appName("reddit-gold-loader")
            .config(
                "spark.jars.packages",
                ",".join(
                    [
                        "org.apache.hadoop:hadoop-aws:3.3.4",
                        "org.postgresql:postgresql:42.7.3",
                    ]
                ),
            )
            .config(
                "spark.hadoop.fs.s3a.access.key",
                self._settings.minio.access_key,
            )
            .config(
                "spark.hadoop.fs.s3a.secret.key",
                self._settings.minio.secret_key,
            )
            .config(
                "spark.hadoop.fs.s3a.endpoint",
                self._settings.minio.s3_endpoint,
            )
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem",
            )
            .getOrCreate()
        )
