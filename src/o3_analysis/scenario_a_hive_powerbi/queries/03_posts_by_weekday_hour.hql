-- Analyze the combined weekday and hourly distribution of top Reddit posts.

SELECT
    year,
    day_of_week,
    CASE day_of_week
        WHEN 'Mon' THEN 1
        WHEN 'Tue' THEN 2
        WHEN 'Wed' THEN 3
        WHEN 'Thu' THEN 4
        WHEN 'Fri' THEN 5
        WHEN 'Sat' THEN 6
        WHEN 'Sun' THEN 7
    END AS weekday_order,
    hour_utc,
    COUNT(*) AS total_posts,
    ROUND(AVG(score), 2) AS avg_score,
    ROUND(PERCENTILE_APPROX(score, 0.5), 2) AS median_score
FROM reddit.posts
GROUP BY year, day_of_week, hour_utc
ORDER BY year, weekday_order, hour_utc;