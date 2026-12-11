-- 会话窗口：窗口边界由数据决定（非对齐窗口）
SELECT window_start, window_end, auction, bidder, price, rownum
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end, auction
            ORDER BY price DESC
        ) AS rownum
    FROM TABLE(SESSION(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '5' SECOND))
)
WHERE rownum <= 2
