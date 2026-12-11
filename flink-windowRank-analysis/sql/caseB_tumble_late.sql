-- 与 caseA 相同的查询，输入多一条迟到记录：window_end = 10:00:10 的窗口已被水位线触发后，
-- 一条 dateTime = 10:00:05 的记录才到达（视图 bid_late）
SELECT window_start, window_end, auction, bidder, price, rownum
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end, auction
            ORDER BY price DESC
        ) AS rownum
    FROM TABLE(TUMBLE(TABLE bid_late, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
)
WHERE rownum <= 3
