from datetime import datetime
from typing import List

import praw

from domain.entities.reddit_post import RedditPost
from shared.config.settings import RedditSettings
from shared.logging.logger import get_logger


class RedditApiClient:
    """Wraps PRAW to fetch Reddit submissions."""

    def __init__(self, settings: RedditSettings) -> None:
        self._settings = settings
        self._logger = get_logger(__name__)
        self._client = praw.Reddit(
            client_id=settings.client_id,
            client_secret=settings.client_secret,
            user_agent=settings.user_agent,
        )

    def fetch_posts(
        self,
        subreddit_name: str,
        since: datetime,
        limit: int,
    ) -> List[RedditPost]:
        subreddit = self._client.subreddit(subreddit_name)
        posts: List[RedditPost] = []
        min_created_utc = int(since.timestamp())

        for submission in subreddit.new(limit=limit):
            if submission.created_utc < min_created_utc:
                continue

            posts.append(
                RedditPost(
                    post_id=submission.id,
                    subreddit=submission.subreddit.display_name,
                    title=submission.title or "",
                    selftext=submission.selftext or "",
                    author_name=getattr(submission.author, "name", None),
                    score=submission.score,
                    upvote_ratio=float(submission.upvote_ratio or 0.0),
                    num_comments=submission.num_comments,
                    created_utc=int(submission.created_utc),
                    permalink=f"https://www.reddit.com{submission.permalink}",
                    url=submission.url,
                    is_nsfw=bool(submission.over_18),
                    is_self=bool(submission.is_self),
                    language=None,
                )
            )

        self._logger.info(
            "Fetched %s posts from subreddit %s",
            len(posts),
            subreddit_name,
        )
        return posts
