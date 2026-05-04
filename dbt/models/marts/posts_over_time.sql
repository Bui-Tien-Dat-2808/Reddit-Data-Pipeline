select
    date_trunc('hour', created_at) as post_hour,
    count(*) as total_posts
from {{ ref('stg_reddit_posts') }}
group by 1
order by 1
