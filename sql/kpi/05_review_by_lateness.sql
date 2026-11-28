WITH order_reviews AS (
    SELECT DISTINCT
        order_id,
        review_score,
        is_late
    FROM fact_order_items
    WHERE order_status = 'delivered'
      AND review_score IS NOT NULL
      AND delivered_date_key IS NOT NULL
      AND estimated_delivery_date_key IS NOT NULL
)
SELECT
    is_late,
    COUNT(*) AS review_count,
    ROUND(AVG(review_score), 2) AS avg_review_score
FROM order_reviews
GROUP BY is_late
ORDER BY is_late;
