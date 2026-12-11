-- Case C: Top-2 per category ordered by an increasing aggregate COUNT(*) (UpdateFastStrategy)
SELECT category, product, cnt, row_num
FROM (
  SELECT category, product, cnt,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY cnt DESC) AS row_num
  FROM (
    SELECT category, product, COUNT(*) AS cnt
    FROM clicks_src
    GROUP BY category, product
  ) agg
) t
WHERE row_num <= 2
