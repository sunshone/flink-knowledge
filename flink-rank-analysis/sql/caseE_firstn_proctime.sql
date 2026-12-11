-- Case E: first N rows per partition, ordered by processing time (AppendOnlyFirstNFunction)
SELECT category, product, row_num
FROM (
  SELECT category, product,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY proctime ASC) AS row_num
  FROM timed_src
) t
WHERE row_num <= 2
