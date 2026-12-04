"""Idempotent MongoDB sink and a SQL/MQL daily volume cross-check."""
import json
import math
import os
from pathlib import Path

import duckdb
import pandas as pd
from pymongo import DESCENDING, MongoClient, ReplaceOne

OUT = Path("output")


def database():
    host = os.environ.get("MONGO_URI") or "127.0.0.1"
    return MongoClient(host, serverSelectionTimeoutMS=3000, tz_aware=True)["crypto_market_pulse"]


def write(frame, source):
    db = database()
    operations = []
    for row in frame.to_dict("records"):
        moment = pd.Timestamp(row["time"])
        pair = row["pair"]
        key = f"{source}:{pair}:{int(moment.timestamp())}"
        alert = bool(row["alert"])
        direction = "up" if row["return_pct"] >= 0 else "down"
        explanation = (f"{pair} moved {direction} {abs(row['return_pct']):.3f}% within the UTC minute. "
                       f"Base volume {row['volume']:.3f}, {int(row['trades']):,} trades. "
                       f"Volume z-score {row['z_volume']:.2f}, model score {row['model_score']:.3f}.")
        document = dict(_id=key, pair=pair, time=moment.to_pydatetime(),
                        date=moment.strftime("%Y-%m-%d"), source=source, alert=alert,
                        volume=float(row["volume"]), trades=int(row["trades"]),
                        return_pct=float(row["return_pct"]), z_volume=float(row["z_volume"]),
                        model_score=float(row["model_score"]), explanation=explanation)
        operations.append(ReplaceOne({"_id": key}, document, upsert=True))
    if operations:
        db.windows.bulk_write(operations, ordered=False)


DAILY = [
    {"$match": {"source": "Binance tick replay"}},
    {"$group": {"_id": {"pair": "$pair", "date": "$date"},
                "volume": {"$sum": "$volume"}, "trades": {"$sum": "$trades"}, "minutes": {"$sum": 1}}},
    {"$sort": {"_id.pair": 1, "_id.date": 1}},
]


def main():
    frame = pd.read_csv(OUT / "replay.csv")
    db = database()
    db.windows.create_index([("source", 1), ("pair", 1), ("date", 1)])
    db.windows.create_index([("source", 1), ("alert", 1), ("pair", 1), ("time", DESCENDING)])
    write(frame, "Binance tick replay")
    sql = duckdb.sql("""
      SELECT pair, CAST(date AS VARCHAR), sum(volume), sum(trades), count(*)
      FROM read_parquet('data/parquet/ticks/**/*.parquet', hive_partitioning=true)
      GROUP BY 1, 2 ORDER BY 1, 2
    """).fetchall()
    mql = list(db.windows.aggregate(DAILY))
    checks = []
    assert len(sql) == len(mql)
    for (pair, date, qty, trades, minutes), actual in zip(sql, mql):
        assert actual["_id"] == {"pair": pair, "date": date}
        matched = (math.isclose(qty, actual["volume"], rel_tol=1e-10, abs_tol=1e-7)
                   and trades == actual["trades"] and minutes == actual["minutes"])
        checks.append(dict(pair=pair, date=date, spark_parquet_duckdb_volume=qty,
                           mongodb_volume=actual["volume"], absolute_difference=abs(qty-actual["volume"]),
                           trades=trades, minutes=minutes, passed=matched))
        assert matched, checks[-1]
    (OUT / "sql_mql_check.json").write_text(json.dumps(checks, indent=2) + "\n")
    print(f"MongoDB {db.client.server_info()['version']}: {len(checks)} groups matched")


if __name__ == "__main__":
    main()
