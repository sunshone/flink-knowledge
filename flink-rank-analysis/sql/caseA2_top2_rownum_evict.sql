-- Case A2: Top-2 per category, WITH row_num in the output (AppendFastStrategy)
SELECT category, product, sales, row_num
FROM (
  SELECT category, product, sales,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY sales DESC) AS row_num
  FROM sales_evict_src
) t
WHERE row_num <= 2
