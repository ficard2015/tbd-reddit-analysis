-- Analyze the relationship between subreddit size and post scores.
-- Normalize subreddit names to avoid case and whitespace mismatches.

SELECT
    s.subreddit AS subreddit,
    s.subscribers AS subscribers,
    COUNT(*) AS total_posts,
    ROUND(AVG(p.score), 2) AS avg_score,
    ROUND(PERCENTILE_APPROX(p.score, 0.5), 2) AS median_score
FROM reddit.posts p
INNER JOIN reddit.subreddits s
    ON LOWER(TRIM(p.subreddit)) = LOWER(TRIM(s.subreddit))
GROUP BY s.subreddit, s.subscribers
ORDER BY s.subscribers DESC;

