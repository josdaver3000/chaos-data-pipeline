-- Ingresos netos por ciudad y categoría, y qué porcentaje representa cada categoría dentro de su ciudad.
-- Las ciudades nulas (no recuperables en silver) se agrupan como '(sin ciudad)' para no perder esos ingresos.
SELECT
    COALESCE(city, '(sin ciudad)')  AS ciudad,
    category                        AS categoria,
    COUNT(*)                        AS pedidos,
    CAST(SUM(total) AS BIGINT)      AS ingresos,
    ROUND(
        100.0 * SUM(total) / SUM(SUM(total)) OVER (PARTITION BY COALESCE(city, '(sin ciudad)')),
        1
    )                               AS pct_de_la_ciudad
FROM silver_ventas
WHERE COALESCE(status, 'desconocido') <> 'cancelado'
GROUP BY COALESCE(city, '(sin ciudad)'), category
ORDER BY ciudad, ingresos DESC
