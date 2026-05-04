from pathlib import Path

from application.services.reddit_ingestion_service import RedditIngestionService


class FetchRedditPostsUseCase:
    """Fetches Reddit posts and stores them locally before upload."""

    def __init__(self, service: RedditIngestionService) -> None:
        self._service = service

    def execute(self) -> Path:
        return self._service.fetch_and_stage()
