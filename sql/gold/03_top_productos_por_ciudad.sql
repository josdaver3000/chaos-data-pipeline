-- Los 3 productos que más ingresos dejan en cada ciudad (RANK sobre una ventana por ciudad).
WITH por_producto AS (
    SELECT
        COALESCE(city, '(sin ciudad)') AS ciudad,
        product                        AS producto,
        CAST(SUM(quantity) AS BIGINT)  AS unidades,
        CAST(SUM(total) AS BIGINT)     AS ingresos
    FROM silver_ventas
    WHERE COALESCE(status, 'desconocido') <> 'cancelado'
    GROUP BY COALESCE(city, '(sin ciudad)'), product
),
ranking AS (
    SELECT
        *,
        RANK() OVER (PARTITION BY ciudad ORDER BY ingresos DESC) AS posicion
    FROM por_producto
)
SELECT ciudad, posicion, producto, unidades, ingresos
FROM ranking
WHERE posicion <= 3
ORDER BY ciudad, posicion, producto
