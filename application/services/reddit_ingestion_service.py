import json
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List

from domain.entities.reddit_post import RedditPost
from infrastructure.database.postgres_client import PostgresClient
from infrastructure.reddit_api.praw_client import RedditApiClient
from shared.config.settings import Settings
from shared.logging.logger import get_logger


class RedditIngestionService:
    """Fetches Reddit data incrementally and stores it as staged raw JSON."""

    def __init__(
        self,
        settings: Settings,
        reddit_client: RedditApiClient,
        postgres_client: PostgresClient,
    ) -> None:
        self._settings = settings
        self._reddit_client = reddit_client
        self._postgres_client = postgres_client
        self._logger = get_logger(__name__)

    def fetch_and_stage(self) -> Path:
        watermark = self._postgres_client.get_pipeline_watermark(
            pipeline_name=self._settings.pipeline_name
        )
        seven_days_ago = datetime.now(tz=timezone.utc) - timedelta(days=7)
        since = max(watermark or seven_days_ago, seven_days_ago)

        self._logger.info("Fetching Reddit posts since %s", since.isoformat())
        posts = self._reddit_client.fetch_posts(
            subreddit_name=self._settings.reddit.subreddit,
            since=since,
            limit=self._settings.reddit.fetch_limit,
        )

        staged_file = self._build_staging_path()
        staged_file.parent.mkdir(parents=True, exist_ok=True)
        self._write_json(posts=posts, destination=staged_file)

        self._logger.info(
            "Fetched %s Reddit posts and staged raw file at %s",
            len(posts),
            staged_file,
        )
        return staged_file

    def _build_staging_path(self) -> Path:
        execution_ts = datetime.now(tz=timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        return self._settings.local_raw_dir / f"reddit_posts_{execution_ts}.json"

    def _write_json(self, posts: List[RedditPost], destination: Path) -> None:
        payload = [asdict(post) for post in posts]
        destination.write_text(
            json.dumps(payload, ensure_ascii=True, indent=2),
            encoding="utf-8",
        )
