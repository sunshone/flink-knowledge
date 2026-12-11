-- Case D: Top-2 per category ordered by SUM(amount), which is not monotonic (RetractStrategy)
SELECT category, product, total, row_num
FROM (
  SELECT category, product, total,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY total DESC) AS row_num
  FROM (
    SELECT category, product, SUM(amount) AS total
    FROM orders_src
    GROUP BY category, product
  ) agg
) t
WHERE row_num <= 2
