-- Case K: DENSE_RANK() in streaming mode is rejected (only ROW_NUMBER is supported)
SELECT category, product, sales, dk
FROM (
  SELECT category, product, sales,
         DENSE_RANK() OVER (PARTITION BY category ORDER BY sales DESC) AS dk
  FROM sales_src
) t
WHERE dk <= 2
