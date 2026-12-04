"""Fit on pre-event candles, calibrate on held-out days, and replay tick minutes."""
from pathlib import Path
import json

import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

OUT = Path("output")
FEATURES = ["volume", "trades", "abs_return"]
KEYS = ["pair", "weekend", "hour"]
CUTOFF = "2025-10-07"
HOLDOUT_END = "2025-10-09"


def enrich(frame):
    frame = frame.copy()
    frame["time"] = pd.to_datetime(frame.minute * 60, unit="s", utc=True)
    frame["hour"] = frame.time.dt.hour
    frame["weekend"] = frame.time.dt.day_of_week >= 5
    frame["return_pct"] = np.log(frame.close / frame.open) * 100
    frame["abs_return"] = frame.return_pct.abs()
    return frame


def fit(train, holdout):
    baseline = train.assign(**{k: np.log1p(train[k]) for k in FEATURES})
    stats = baseline.groupby(KEYS)[FEATURES].agg(["mean", "std"])
    stats.columns = ["_".join(c) for c in stats.columns]
    stats = stats.reset_index()
    forest = IsolationForest(n_estimators=100, max_samples=1024, random_state=42, n_jobs=2)
    forest.fit(zscores(train, stats)[[f"z_{k}" for k in FEATURES]])
    calibration = score(holdout, stats, forest)
    thresholds = calibration.groupby("pair").agg(
        model_threshold=("model_score", lambda x: x.quantile(.995)),
        z_threshold=("max_z", lambda x: x.quantile(.995)))
    return stats, forest, thresholds


def zscores(frame, stats):
    result = frame.merge(stats, on=KEYS, how="left", validate="many_to_one")
    if result.filter(like="_std").isna().any().any():
        raise ValueError("Missing historical baseline for at least one pair and hour")
    for key in FEATURES:
        result[f"z_{key}"] = (np.log1p(result[key]) - result[f"{key}_mean"]) / result[f"{key}_std"].clip(lower=.03)
    return result


def score(frame, stats, forest, thresholds=None):
    result = zscores(frame, stats)
    z = [f"z_{k}" for k in FEATURES]
    result["model_score"] = -forest.score_samples(result[z])
    result["max_z"] = result[z].max(axis=1)
    if thresholds is not None:
        result = result.join(thresholds, on="pair")
        result["z_alert"] = result.max_z >= result.z_threshold
        result["model_alert"] = result.model_score >= result.model_threshold
        result["alert"] = result.z_alert & result.model_alert
    return result


def fit_history(candles):
    train = candles[candles.date < CUTOFF]
    holdout = candles[candles.date.between(CUTOFF, HOLDOUT_END)]
    return fit(train, holdout)


def main():
    OUT.mkdir(exist_ok=True)
    db = duckdb.connect()
    db.execute("SET TimeZone='UTC'")
    candles = enrich(db.sql("""
        SELECT pair, CAST(date AS VARCHAR) AS date, opened // 60000 AS minute,
               open, close, volume, trades
        FROM read_parquet('data/parquet/candles/**/*.parquet', hive_partitioning=true)
    """).df())
    ticks = enrich(db.sql("""
        SELECT pair, CAST(date AS VARCHAR) AS date, minute, open, close, volume, trades
        FROM read_parquet('data/parquet/ticks/**/*.parquet', hive_partitioning=true)
    """).df())
    stats, forest, thresholds = fit_history(candles)
    replay = score(ticks, stats, forest, thresholds).sort_values(["minute", "pair"])
    kept = ["pair", "date", "time", "minute", "open", "close", "volume", "trades", "return_pct",
            "z_volume", "z_trades", "z_abs_return", "model_score", "max_z", "z_alert", "model_alert", "alert"]
    replay[kept].to_csv(OUT / "replay.csv", index=False)
    for name in ("eda", "reconcile", "hourly"):
        db.execute(Path(f"sql/{name}.sql").read_text()).df().to_csv(OUT / f"{name}.csv", index=False)
    db.sql("SELECT * FROM read_json_auto('data/parquet/tick_profile/*.json') ORDER BY pair,date").df().to_csv(
        OUT / "tick_profile.csv", index=False)
    holdout = score(candles[candles.date.between(CUTOFF, HOLDOUT_END)], stats, forest, thresholds)
    comparison = pd.concat([holdout[holdout.date < "2025-10-09"].assign(split="calibration"),
                            replay.assign(split=replay.date.map({"2025-10-09": "calibration tick parity",
                                                               "2025-10-10": "stress replay"}))])
    summary = comparison.groupby(["split", "pair"]).agg(
        windows=("alert", "size"), z_alerts=("z_alert", "sum"), model_alerts=("model_alert", "sum"),
        combined=("alert", "sum"), max_abs_return=("abs_return", "max"), max_volume=("volume", "max"))
    summary.to_csv(OUT / "evaluation.csv")
    thresholds.to_csv(OUT / "thresholds.csv")
    db.sql("""
      WITH c AS (SELECT pair, CAST(date AS VARCHAR) AS date, opened//60000 AS minute,
                        volume, ln(close/open)*100 AS ret
                 FROM read_parquet('data/parquet/candles/**/*.parquet', hive_partitioning=true))
      SELECT pair, date, minute, sum(volume) OVER w AS volume_15m,
             sqrt(sum(ret*ret) OVER w) AS realized_volatility_15m_pct
      FROM c WINDOW w AS (PARTITION BY pair ORDER BY minute RANGE BETWEEN 14 PRECEDING AND CURRENT ROW)
      ORDER BY pair, minute
    """).df().to_csv(OUT / "rolling.csv", index=False)
    evidence = []
    for pair, frame in replay[replay.date == "2025-10-10"].groupby("pair"):
        trough = frame.loc[frame.return_pct.idxmin()]
        before = frame[(frame.minute < trough.minute) & (frame.minute >= trough.minute - 60) & frame.alert]
        evidence.append(dict(pair=pair, worst_minute=str(trough.time), worst_return=float(trough.return_pct),
                             alerts_in_prior_hour=len(before),
                             first_prior_alert=None if before.empty else str(before.iloc[0].time),
                             lead_minutes=None if before.empty else int(trough.minute - before.iloc[0].minute)))
    (OUT / "event.json").write_text(json.dumps(evidence, indent=2) + "\n")


if __name__ == "__main__":
    main()
