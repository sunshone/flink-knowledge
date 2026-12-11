-- Case G: the Top-N bound comes from an input column (VariableRankRange)
SELECT category, product, sales, row_num
FROM (
  SELECT category, product, sales, max_n,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY sales DESC) AS row_num
  FROM limits_src
) t
WHERE row_num <= max_n
