SELECT
    c.state,
    COUNT(*) AS delivered_items,
    ROUND(AVG(dd.full_date - dp.full_date), 2) AS avg_delivery_days
FROM fact_order_items f
JOIN dim_customer c ON c.customer_key = f.customer_key
JOIN dim_date dp ON dp.date_key = f.purchase_date_key
JOIN dim_date dd ON dd.date_key = f.delivered_date_key
WHERE f.order_status = 'delivered'
  AND f.delivered_date_key IS NOT NULL
GROUP BY c.state
ORDER BY avg_delivery_days DESC;
