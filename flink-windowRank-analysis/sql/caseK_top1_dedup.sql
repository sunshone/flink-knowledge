-- Top-1、按时间属性排序、不输出排名列：优化为 WindowDeduplicate
SELECT window_start, window_end, auction, bidder, price, `dateTime`
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end, auction
            ORDER BY `dateTime` DESC
        ) AS rownum
    FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
)
WHERE rownum = 1
