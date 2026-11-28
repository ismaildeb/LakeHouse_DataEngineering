WITH delivered_items AS (
    SELECT *
    FROM fact_order_items
    WHERE order_status = 'delivered'
),
seller_order_reviews AS (
    SELECT
        seller_key,
        order_id,
        MAX(review_score) AS review_score
    FROM delivered_items
    WHERE review_score IS NOT NULL
    GROUP BY seller_key, order_id
),
seller_review_scores AS (
    SELECT
        seller_key,
        AVG(review_score) AS avg_review_score
    FROM seller_order_reviews
    GROUP BY seller_key
)
SELECT
    s.seller_key,
    s.city,
    s.state,
    COUNT(*) AS items_sold,
    ROUND(SUM(f.price)::numeric, 2) AS revenue,
    ROUND(sr.avg_review_score, 2) AS avg_review_score,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE f.is_late)
        / NULLIF(
            COUNT(*) FILTER (
                WHERE f.delivered_date_key IS NOT NULL
                  AND f.estimated_delivery_date_key IS NOT NULL
            ),
            0
        ),
        2
    ) AS late_rate_pct
FROM delivered_items f
JOIN dim_seller s ON s.seller_key = f.seller_key
LEFT JOIN seller_review_scores sr ON sr.seller_key = s.seller_key
GROUP BY s.seller_key, s.city, s.state, sr.avg_review_score
ORDER BY revenue DESC;
