select
    subreddit,
    count(*) as total_posts
from {{ ref('stg_reddit_posts') }}
group by subreddit
order by total_posts desc
