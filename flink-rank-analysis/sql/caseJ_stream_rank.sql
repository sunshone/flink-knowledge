-- Case J: RANK() in streaming mode is rejected (only ROW_NUMBER is supported)
SELECT category, product, sales, rk
FROM (
  SELECT category, product, sales,
         RANK() OVER (PARTITION BY category ORDER BY sales DESC) AS rk
  FROM sales_src
) t
WHERE rk <= 2
