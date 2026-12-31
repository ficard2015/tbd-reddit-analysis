-- Analyze the evolution of post scores by content type and year.

SELECT
    year,
    content_type,
    COUNT(*) AS total_posts,
    ROUND(AVG(score), 2) AS avg_score,
    ROUND(PERCENTILE_APPROX(score, 0.5), 2) AS median_score
FROM reddit.posts
GROUP BY year, content_type
ORDER BY year, avg_score DESC;