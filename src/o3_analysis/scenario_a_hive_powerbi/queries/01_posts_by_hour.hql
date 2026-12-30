-- Analyze the hourly distribution and scores of top Reddit posts by year.

SELECT
    year,
    hour_utc,
    COUNT(*) AS total_posts,
    ROUND(AVG(score), 2) AS avg_score,
    ROUND(PERCENTILE_APPROX(score, 0.5), 2) AS median_score
FROM reddit.posts
GROUP BY year, hour_utc
ORDER BY year, hour_utc;