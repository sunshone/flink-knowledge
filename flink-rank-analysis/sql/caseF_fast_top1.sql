-- Case F: Top-1 per category (FastTop1Function)
SELECT category, product, sales, row_num
FROM (
  SELECT category, product, sales,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY sales DESC) AS row_num
  FROM sales_src
) t
WHERE row_num <= 1
