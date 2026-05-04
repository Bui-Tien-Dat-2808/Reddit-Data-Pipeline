with source_data as (
    select
        post_id,
        subreddit,
        title,
        selftext,
        author_name,
        score,
        upvote_ratio,
        num_comments,
        to_timestamp(created_utc) as created_at,
        permalink,
        url,
        is_nsfw,
        is_self,
        language,
        ingested_at
    from {{ source('raw', 'fact_reddit_posts') }}
)

select *
from source_data
