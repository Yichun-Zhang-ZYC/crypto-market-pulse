"""Spark Structured Streaming over atomic JSON drops from Coinbase or a tick replay."""
import argparse
import os
from pathlib import Path

import duckdb
from pyspark.sql import SparkSession, functions as F

from pulse.model import enrich, fit_history, score
from pulse.store import write

SCHEMA = "pair string, ts_us long, id string, price double, quantity double, trades long"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("live", "replay"))
    args = parser.parse_args()
    source = "Coinbase live / Binance reference" if args.mode == "live" else "Binance Spark stream replay"
    root = Path(os.environ.get("PULSE_STREAM_ROOT", "data/stream")) / args.mode
    inbox = root / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    candles = enrich(duckdb.sql("""
        SELECT pair, CAST(date AS VARCHAR) AS date, opened // 60000 AS minute, open, close, volume, trades
        FROM read_parquet('data/parquet/candles/**/*.parquet', hive_partitioning=true)
    """).df())
    stats, forest, thresholds = fit_history(candles)
    spark = (SparkSession.builder.appName("Crypto Market Pulse stream")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    trades = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1 if args.mode == "replay" else 1000).json(str(inbox))
              .where("pair IN ('BTCUSDT','ETHUSDT') AND id IS NOT NULL AND price > 0 AND quantity > 0 AND trades > 0")
              .withColumn("event_time", F.expr("timestamp_micros(ts_us)"))
              .withWatermark("event_time", "2 minutes")
              .dropDuplicatesWithinWatermark(["pair", "id"]))
    order = F.struct("ts_us", "id")
    windows = (trades.groupBy("pair", F.window("event_time", "1 minute"))
               .agg(F.min_by("price", order).alias("open"), F.max_by("price", order).alias("close"),
                    F.sum("quantity").alias("volume"), F.sum("trades").alias("trades"))
               .selectExpr("pair", "CAST(unix_timestamp(window.start) DIV 60 AS BIGINT) AS minute",
                           "open", "close", "volume", "trades"))

    def persist(batch, batch_id):
        frame = batch.toPandas()
        if frame.empty:
            return
        scored = score(enrich(frame), stats, forest, thresholds)
        write(scored, source)
        print(f"batch={batch_id} windows={len(frame)} alerts={int(scored.alert.sum())}", flush=True)

    builder = (windows.writeStream.outputMode("append").foreachBatch(persist)
               .option("checkpointLocation", str(root / "checkpoint")))
    query = (builder.trigger(availableNow=True) if args.mode == "replay"
             else builder.trigger(processingTime="10 seconds")).start()
    query.awaitTermination()


if __name__ == "__main__":
    main()
