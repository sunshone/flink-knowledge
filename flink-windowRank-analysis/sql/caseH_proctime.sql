-- 处理时间窗口：翻译为 Transformation 时被拒绝（视图 bid_pt 的 pt 是 PROCTIME()）
SELECT window_start, window_end, auction, bidder, price, rownum
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end, auction
            ORDER BY price DESC
        ) AS rownum
    FROM TABLE(TUMBLE(TABLE bid_pt, DESCRIPTOR(pt), INTERVAL '10' SECOND))
)
WHERE rownum <= 3
