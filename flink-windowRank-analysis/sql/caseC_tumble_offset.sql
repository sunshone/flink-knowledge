-- 带偏移的排名范围：只要第 2、3 名（rankStart = 2，rankEnd = 3）
SELECT window_start, window_end, auction, bidder, price, rownum
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end, auction
            ORDER BY price DESC
        ) AS rownum
    FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
)
WHERE rownum BETWEEN 2 AND 3
