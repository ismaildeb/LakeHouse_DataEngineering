SELECT
    COUNT(*) FILTER (WHERE is_late) * 100.0 / NULLIF(COUNT(*), 0) AS late_delivery_rate_pct
FROM fact_order_items
WHERE order_status = 'delivered'
  AND delivered_date_key IS NOT NULL
  AND estimated_delivery_date_key IS NOT NULL;
