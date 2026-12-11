-- Case H (batch mode): RANK() with a constant range -> two-phase BatchExecRank
SELECT category, product, sales, rk
FROM (
  SELECT category, product, sales,
         RANK() OVER (PARTITION BY category ORDER BY sales DESC) AS rk
  FROM sales_src
) t
WHERE rk <= 2
