SELECT
    s.seller_key,
    s.city,
    s.state,
    COUNT(*) AS items_sold,
    ROUND(SUM(f.price)::numeric, 2) AS revenue,
    ROUND(AVG(f.review_score), 2) AS avg_review_score,
    ROUND(100.0 * COUNT(*) FILTER (WHERE f.is_late) / NULLIF(COUNT(*), 0), 2) AS late_rate_pct
FROM fact_order_items f
JOIN dim_seller s ON s.seller_key = f.seller_key
GROUP BY s.seller_key, s.city, s.state
ORDER BY revenue DESC;
