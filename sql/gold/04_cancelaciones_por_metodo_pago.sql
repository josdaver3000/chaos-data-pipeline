-- Tasa de cancelación por método de pago (usa TODOS los pedidos, incluidos los cancelados).
SELECT
    COALESCE(payment_method, 'desconocido')                                   AS metodo_pago,
    COUNT(*)                                                                  AS pedidos,
    COUNT(*) FILTER (WHERE status = 'cancelado')                              AS cancelados,
    ROUND(100.0 * COUNT(*) FILTER (WHERE status = 'cancelado') / COUNT(*), 1) AS tasa_cancelacion_pct
FROM silver_ventas
GROUP BY 1
ORDER BY tasa_cancelacion_pct DESC, metodo_pago
