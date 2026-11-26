SELECT
    is_late,
    COUNT(*) AS review_count,
    ROUND(AVG(review_score), 2) AS avg_review_score
FROM fact_order_items
WHERE review_score IS NOT NULL
  AND delivered_date_key IS NOT NULL
GROUP BY is_late
ORDER BY is_late;
