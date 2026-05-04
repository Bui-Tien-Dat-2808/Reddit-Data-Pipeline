from domain.use_cases.fetch_reddit_posts import FetchRedditPostsUseCase
from application.services.reddit_ingestion_service import RedditIngestionService
from infrastructure.database.postgres_client import PostgresClient
from infrastructure.reddit_api.praw_client import RedditApiClient
from shared.config.settings import get_settings


def main() -> None:
    settings = get_settings()
    service = RedditIngestionService(
        settings=settings,
        reddit_client=RedditApiClient(settings.reddit),
        postgres_client=PostgresClient(settings.postgres),
    )
    FetchRedditPostsUseCase(service).execute()


if __name__ == "__main__":
    main()
