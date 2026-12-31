-- Analyze the evolution of post content types by year.

SELECT
    year,
    content_type,
    COUNT(*) AS total_posts
FROM reddit.posts
GROUP BY year, content_type
ORDER BY year, total_posts DESC;