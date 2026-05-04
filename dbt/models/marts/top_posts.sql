select
    post_id,
    subreddit,
    title,
    score,
    num_comments,
    permalink,
    created_at
from {{ ref('stg_reddit_posts') }}
order by score desc, num_comments desc
