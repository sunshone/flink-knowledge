-- 窗口 Top-N 的基本形态：10 秒滚动窗口内，每个 auction 取 price 最高的前 3 条，输出排名列
SELECT window_start, window_end, auction, bidder, price, rownum
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end, auction
            ORDER BY price DESC
        ) AS rownum
    FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
)
WHERE rownum <= 3
