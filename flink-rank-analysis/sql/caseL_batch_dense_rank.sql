-- Case L (batch mode): DENSE_RANK() with a constant range -> stays an OVER aggregate
SELECT category, product, sales, dk
FROM (
  SELECT category, product, sales,
         DENSE_RANK() OVER (PARTITION BY category ORDER BY sales DESC) AS dk
  FROM sales_src
) t
WHERE dk <= 2
