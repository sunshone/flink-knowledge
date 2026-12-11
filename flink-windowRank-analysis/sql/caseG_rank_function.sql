-- 排名函数换成 RANK()：翻译为 Transformation 时被拒绝
SELECT window_start, window_end, auction, bidder, price, rk
FROM (
    SELECT *,
        RANK() OVER (
            PARTITION BY window_start, window_end, auction
            ORDER BY price DESC
        ) AS rk
    FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
)
WHERE rk <= 3
