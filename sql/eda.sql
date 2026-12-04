WITH features AS (
    SELECT pair, date, volume, trades, high, low, open, close,
           ln(nullif(close,0)/nullif(open,0))*100 AS return_pct,
           date_part('hour', to_timestamp(opened/1000)) AS utc_hour
    FROM read_parquet('data/parquet/candles/**/*.parquet', hive_partitioning = true)
)
SELECT pair, CASE WHEN date = '2025-10-10' THEN 'stress'
                  WHEN date BETWEEN '2025-10-07' AND '2025-10-09' THEN 'holdout'
                  WHEN date < '2025-10-07' THEN 'fit' ELSE 'post-event' END AS split,
       count(*) AS rows, count(*) - count(volume) AS missing_volume,
       count(*) FILTER (WHERE volume = 0) AS zero_volume,
       count(*) FILTER (WHERE open IS NULL OR close IS NULL OR high IS NULL OR low IS NULL OR trades IS NULL) AS missing_fields,
       count(*) FILTER (WHERE low > least(open,close) OR high < greatest(open,close) OR volume < 0) AS invalid_ohlc,
       quantile_cont(volume, [0.5, 0.95, 0.99]) AS volume_quantiles,
       quantile_cont(abs(return_pct), [0.5, 0.95, 0.99]) AS abs_return_quantiles,
       max(volume) AS maximum_volume, max(abs(return_pct)) AS maximum_abs_return
FROM features GROUP BY ALL ORDER BY 1, 2;
