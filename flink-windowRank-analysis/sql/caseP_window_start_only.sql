-- PARTITION BY 只含 window_start、不含 window_end：同样不是窗口 Top-N
SELECT window_start, window_end, auction, bidder, price, rownum
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY window_start, auction
            ORDER BY price DESC
        ) AS rownum
    FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
)
WHERE rownum <= 3
