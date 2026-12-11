-- 批模式下执行与 caseA 相同的查询（输入为同一份固定数据的 CSV 文件 bid_batch）
SELECT window_start, window_end, auction, bidder, price, rownum
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end, auction
            ORDER BY price DESC
        ) AS rownum
    FROM TABLE(TUMBLE(TABLE bid_batch, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
)
WHERE rownum <= 3
