"""Parse verified archives with Spark and write partitioned minute features."""
from pyspark.sql import SparkSession, functions as F

CANDLE_SCHEMA = ("opened long, open double, high double, low double, close double, volume double,"
                 "closed long, quote_volume double, trades long, taker_base double, taker_quote double, ignore string")
TICK_SCHEMA = ("id long, price double, qty double, first_id long, last_id long,"
               "stamp long, maker boolean, best boolean")


def read(spark, kind, schema):
    return (spark.read.schema(schema).option("recursiveFileLookup", "true").option("pathGlobFilter", "*.csv")
            .csv(f"data/raw/{kind}")
            .withColumn("pair", F.regexp_extract(F.input_file_name(), r"/([A-Z]+USDT)/", 1))
            .withColumn("date", F.regexp_extract(F.input_file_name(), r"/(\d{4}-\d{2}-\d{2})\.csv", 1)))


def main():
    spark = (SparkSession.builder.appName("Crypto Market Pulse batch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    candles = read(spark, "klines", CANDLE_SCHEMA)
    for field in ("opened", "closed"):
        candles = candles.withColumn(field, F.when(F.col(field) >= 10**15, F.expr(f"{field} DIV 1000")).otherwise(F.col(field)))
    candles.write.mode("overwrite").partitionBy("pair", "date").parquet("data/parquet/candles")
    ticks = read(spark, "aggTrades", TICK_SCHEMA)
    ticks = ticks.withColumn("epoch_us", F.when(F.col("stamp") >= 10**15, F.col("stamp")).otherwise(F.col("stamp") * 1000))
    valid = (F.col("id").isNotNull() & (F.col("price") > 0) & (F.col("qty") > 0)
             & (F.col("first_id") <= F.col("last_id")) & (F.col("epoch_us") > 0)
             & (F.to_date(F.expr("timestamp_micros(epoch_us)")) == F.to_date("date")))
    ticks = ticks.withColumn("valid", F.coalesce(valid, F.lit(False)))
    (ticks.groupBy("pair", "date").agg(F.count("*").alias("raw_rows"), F.countDistinct("id").alias("distinct_ids"),
            F.sum((~F.col("valid")).cast("int")).alias("invalid_rows"),
            F.sum(F.col("maker").isNull().cast("int")).alias("missing_side"),
            F.min("qty").alias("min_qty"), F.max("qty").alias("max_qty"))
          .coalesce(1).write.mode("overwrite").json("data/parquet/tick_profile"))
    keyed = F.struct("epoch_us", "id")
    minutes = (ticks.filter("valid").dropDuplicates(["pair", "date", "id"])
               .withColumn("minute", F.expr("epoch_us DIV 60000000"))
               .groupBy("pair", "date", "minute")
               .agg(F.min_by("price", keyed).alias("open"), F.max_by("price", keyed).alias("close"),
                    F.sum("qty").alias("volume"), F.sum(F.col("last_id") - F.col("first_id") + 1).alias("trades"),
                    F.count("*").alias("aggregate_messages")))
    minutes.write.mode("overwrite").partitionBy("pair", "date").parquet("data/parquet/ticks")
    spark.stop()


if __name__ == "__main__":
    main()
