-- 示例作业：过滤后按品类聚合，写入 blackhole sink
INSERT INTO bh_sink
SELECT category, SUM(sales) AS total, COUNT(*) AS cnt
FROM sales_src
WHERE sales > 15
GROUP BY category
