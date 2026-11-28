SELECT
    COALESCE(p.category_name_english, p.category_name, 'Unknown') AS category,
    ROUND(SUM(f.price)::numeric, 2) AS revenue
FROM fact_order_items f
JOIN dim_product p ON p.product_key = f.product_key
WHERE f.order_status = 'delivered'
GROUP BY COALESCE(p.category_name_english, p.category_name, 'Unknown')
ORDER BY revenue DESC;
