from contextlib import contextmanager
from datetime import datetime
from typing import Generator, Optional

import psycopg2
from psycopg2.extensions import connection as PsycopgConnection

from shared.config.settings import PostgresSettings


class PostgresClient:
    """Encapsulates PostgreSQL connectivity and warehouse metadata state."""

    def __init__(self, settings: PostgresSettings) -> None:
        self._settings = settings

    @contextmanager
    def _connect(self) -> Generator[PsycopgConnection, None, None]:
        connection = psycopg2.connect(
            host=self._settings.host,
            port=self._settings.port,
            dbname=self._settings.database,
            user=self._settings.user,
            password=self._settings.password,
        )
        try:
            yield connection
        finally:
            connection.close()

    def get_pipeline_watermark(self, pipeline_name: str) -> Optional[datetime]:
        self.ensure_pipeline_state_table()
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT last_created_at
                    FROM metadata.pipeline_state
                    WHERE pipeline_name = %s
                    """,
                    (pipeline_name,),
                )
                row = cursor.fetchone()
                return row[0] if row else None

    def upsert_pipeline_watermark(
        self,
        pipeline_name: str,
        watermark: datetime,
    ) -> None:
        self.ensure_pipeline_state_table()
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO metadata.pipeline_state (pipeline_name, last_created_at)
                    VALUES (%s, %s)
                    ON CONFLICT (pipeline_name)
                    DO UPDATE SET last_created_at = EXCLUDED.last_created_at
                    """,
                    (pipeline_name, watermark),
                )
            connection.commit()

    def ensure_pipeline_state_table(self) -> None:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute("CREATE SCHEMA IF NOT EXISTS metadata")
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS metadata.pipeline_state (
                        pipeline_name TEXT PRIMARY KEY,
                        last_created_at TIMESTAMPTZ NOT NULL
                    )
                    """
                )
            connection.commit()

    def ensure_warehouse_schema(self) -> None:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute("CREATE SCHEMA IF NOT EXISTS raw")
                cursor.execute("CREATE SCHEMA IF NOT EXISTS analytics")
                cursor.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {self._settings.fact_table_name} (
                        post_id TEXT PRIMARY KEY,
                        subreddit TEXT NOT NULL,
                        title TEXT NOT NULL,
                        selftext TEXT,
                        author_name TEXT,
                        score INTEGER,
                        upvote_ratio DOUBLE PRECISION,
                        num_comments INTEGER,
                        created_utc BIGINT NOT NULL,
                        permalink TEXT,
                        url TEXT,
                        is_nsfw BOOLEAN,
                        is_self BOOLEAN,
                        language TEXT,
                        ingested_at TIMESTAMPTZ
                    )
                    """
                )
                cursor.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {self._settings.staging_table_name} (
                        post_id TEXT,
                        subreddit TEXT,
                        title TEXT,
                        selftext TEXT,
                        author_name TEXT,
                        score INTEGER,
                        upvote_ratio DOUBLE PRECISION,
                        num_comments INTEGER,
                        created_utc BIGINT,
                        permalink TEXT,
                        url TEXT,
                        is_nsfw BOOLEAN,
                        is_self BOOLEAN,
                        language TEXT,
                        ingested_at TIMESTAMPTZ
                    )
                    """
                )
            connection.commit()

    def merge_staging_into_fact(self) -> None:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    f"""
                    INSERT INTO {self._settings.fact_table_name} (
                        post_id,
                        subreddit,
                        title,
                        selftext,
                        author_name,
                        score,
                        upvote_ratio,
                        num_comments,
                        created_utc,
                        permalink,
                        url,
                        is_nsfw,
                        is_self,
                        language,
                        ingested_at
                    )
                    SELECT
                        post_id,
                        subreddit,
                        title,
                        selftext,
                        author_name,
                        score,
                        upvote_ratio,
                        num_comments,
                        created_utc,
                        permalink,
                        url,
                        is_nsfw,
                        is_self,
                        language,
                        ingested_at
                    FROM {self._settings.staging_table_name}
                    ON CONFLICT (post_id)
                    DO UPDATE SET
                        subreddit = EXCLUDED.subreddit,
                        title = EXCLUDED.title,
                        selftext = EXCLUDED.selftext,
                        author_name = EXCLUDED.author_name,
                        score = EXCLUDED.score,
                        upvote_ratio = EXCLUDED.upvote_ratio,
                        num_comments = EXCLUDED.num_comments,
                        created_utc = EXCLUDED.created_utc,
                        permalink = EXCLUDED.permalink,
                        url = EXCLUDED.url,
                        is_nsfw = EXCLUDED.is_nsfw,
                        is_self = EXCLUDED.is_self,
                        language = EXCLUDED.language,
                        ingested_at = EXCLUDED.ingested_at
                    """
                )
                cursor.execute(f"TRUNCATE TABLE {self._settings.staging_table_name}")
            connection.commit()
