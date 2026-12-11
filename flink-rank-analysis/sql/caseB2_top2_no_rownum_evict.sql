-- Case B2: Top-2 per category, WITHOUT row_num in the output (No Ranking Output Optimization)
SELECT category, product, sales
FROM (
  SELECT category, product, sales,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY sales DESC) AS row_num
  FROM sales_evict_src
) t
WHERE row_num <= 2
