-- Case I (batch mode): ROW_NUMBER() with a constant range -> stays an OVER aggregate
SELECT category, product, sales, rn
FROM (
  SELECT category, product, sales,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY sales DESC) AS rn
  FROM sales_src
) t
WHERE rn <= 2
