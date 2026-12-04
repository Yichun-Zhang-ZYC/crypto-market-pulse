-- Balance the chart by showing UTC hour and day type separately for each market.
WITH base AS (
    SELECT pair, hour(to_timestamp(opened/1000)) AS utc_hour,
           dayofweek(to_timestamp(opened/1000)) IN (0,6) AS weekend,
           volume, ln(close/open)*100 AS minute_return
    FROM read_parquet('data/parquet/candles/**/*.parquet', hive_partitioning=true)
    WHERE date < DATE '2025-10-07'
)
SELECT pair, utc_hour, weekend, count(*) AS windows,
       median(volume) AS median_base_volume,
       quantile_cont(volume,0.95) AS p95_base_volume,
       median(abs(minute_return)) AS median_absolute_return_pct
FROM base GROUP BY ALL ORDER BY pair, weekend, utc_hour;
