from dataclasses import dataclass
from typing import Optional


@dataclass(slots=True)
class RedditPost:
    """Represents a Reddit post in the pipeline."""

    post_id: str
    subreddit: str
    title: str
    selftext: str
    author_name: Optional[str]
    score: int
    upvote_ratio: float
    num_comments: int
    created_utc: int
    permalink: str
    url: str
    is_nsfw: bool
    is_self: bool
    language: Optional[str] = None
