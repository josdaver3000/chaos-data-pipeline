-- Ventas netas por día (los pedidos cancelados no cuentan como ingreso).
-- Funciones de ventana: acumulado (SUM OVER) y variación contra el día anterior (LAG).
WITH diario AS (
    SELECT
        CAST(order_date AS DATE) AS fecha,
        COUNT(*)                 AS pedidos,
        CAST(SUM(quantity) AS BIGINT) AS unidades,
        CAST(SUM(total) AS BIGINT)    AS ingresos
    FROM silver_ventas
    WHERE COALESCE(status, 'desconocido') <> 'cancelado'
    GROUP BY 1
)
SELECT
    fecha,
    pedidos,
    unidades,
    ingresos,
    ROUND(ingresos * 1.0 / pedidos, 0)                 AS ticket_promedio,
    CAST(SUM(ingresos) OVER (ORDER BY fecha) AS BIGINT) AS ingresos_acumulados,
    ingresos - LAG(ingresos) OVER (ORDER BY fecha)     AS variacion_vs_dia_anterior
FROM diario
ORDER BY fecha