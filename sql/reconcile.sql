-- Each output row compares independently aggregated tick files with exchange candles.
WITH candles AS (
    SELECT pair, CAST(date AS VARCHAR) AS date, opened // 60000 AS minute,
           open, close, volume, trades
    FROM read_parquet('data/parquet/candles/**/*.parquet', hive_partitioning = true)
    WHERE date IN ('2025-10-09', '2025-10-10')
), ticks AS (
    SELECT * REPLACE (CAST(date AS VARCHAR) AS date)
    FROM read_parquet('data/parquet/ticks/**/*.parquet', hive_partitioning = true)
)
SELECT coalesce(c.pair, t.pair) AS pair, coalesce(c.date, t.date) AS date,
       count(*) AS minutes,
       count(*) FILTER (WHERE c.minute IS NULL OR t.minute IS NULL) AS missing_minutes,
       count(*) FILTER (WHERE c.pair IS NOT NULL AND t.pair IS NOT NULL
         AND (c.trades <> t.trades OR abs(c.volume-t.volume) > 1e-7
              OR c.open <> t.open OR c.close <> t.close)) AS mismatched_minutes,
       sum(t.aggregate_messages) AS aggregate_messages,
       sum(t.trades) AS tick_trades, sum(c.trades) AS candle_trades,
       sum(t.volume) AS tick_base_volume, sum(c.volume) AS candle_base_volume
FROM candles c FULL OUTER JOIN ticks t USING (pair, date, minute)
GROUP BY 1, 2 ORDER BY 1, 2;
