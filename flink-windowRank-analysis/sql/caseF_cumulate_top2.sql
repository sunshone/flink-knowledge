-- 累积窗口：最长 10 秒、步长 5 秒，窗口 [00:00, 00:05) 之后扩展为 [00:00, 00:10)
SELECT window_start, window_end, auction, bidder, price, rownum
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end, auction
            ORDER BY price DESC
        ) AS rownum
    FROM TABLE(CUMULATE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '5' SECOND, INTERVAL '10' SECOND))
)
WHERE rownum <= 2
