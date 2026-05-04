from datetime import datetime, timedelta, timezone

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

from shared.config.settings import Settings
from shared.logging.logger import get_logger


class SparkProcessingService:
    """Processes bronze JSON files into cleaned silver Parquet data."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._logger = get_logger(__name__)

    def process_bronze_to_silver(self) -> str:
        self._logger.info("Starting PySpark silver processing job")
        spark = self._build_spark_session()
        bronze_path = self._settings.minio.bronze_s3a_uri
        silver_path = self._settings.minio.silver_s3a_uri
        min_created_utc = int(
            (datetime.now(tz=timezone.utc) - timedelta(days=7)).timestamp()
        )

        try:
            raw_df = spark.read.option("multiline", "true").json(bronze_path)
            cleaned_df = (
                raw_df.filter(F.col("created_utc") >= F.lit(min_created_utc))
                .filter(F.col("title").isNotNull() & (F.length(F.trim("title")) > 0))
                .filter(
                    F.col("selftext").isNull() | (F.length(F.trim("selftext")) >= 10)
                )
                .withColumn("title", self._normalize_text("title"))
                .withColumn("selftext", self._normalize_text("selftext"))
                .withColumn("subreddit", F.lower(F.col("subreddit")))
                .withColumn("author_name", F.lower(F.col("author_name")))
                .withColumn("ingested_at", F.current_timestamp())
                .dropDuplicates(["post_id"])
                .select(
                    "post_id",
                    "subreddit",
                    "title",
                    "selftext",
                    "author_name",
                    "score",
                    "upvote_ratio",
                    "num_comments",
                    "created_utc",
                    "permalink",
                    "url",
                    "is_nsfw",
                    "is_self",
                    "language",
                    "ingested_at",
                )
            )

            self._logger.info("Writing cleaned silver data to %s", silver_path)
            cleaned_df.write.mode("overwrite").parquet(silver_path)
            return silver_path
        finally:
            spark.stop()

    def _build_spark_session(self) -> SparkSession:
        return (
            SparkSession.builder.appName("reddit-silver-processing")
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

    @staticmethod
    def _normalize_text(column_name: str) -> Column:
        return F.trim(
            F.regexp_replace(
                F.lower(F.coalesce(F.col(column_name), F.lit(""))),
                r"[^a-z0-9\s]",
                " ",
            )
        )
