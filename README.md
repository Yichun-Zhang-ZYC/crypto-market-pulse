# Crypto Market Pulse
**Kely (Yichun) Zhang · Big Data and Cloud Engineering**

Exchange surveillance analysts and collateral risk teams need to spot unusual trading while they can still inspect quotes, positions, and liquidity. This project scores BTC and ETH spot activity against pair-specific historical behavior and lets an analyst inspect the trades and model evidence behind the alert.

```mermaid
flowchart LR
  B["Binance archives"] --> S["Spark batch"]
  S --> P["Partitioned Parquet"]
  P --> D["DuckDB and model fitting"]
  C["Coinbase WebSocket or Binance replay"] --> T["Spark Structured Streaming"]
  D --> T
  T --> M["MongoDB"]
  D --> U["Streamlit"]
  M --> U
```

## Sources and scope

| Source | Measured coverage | Access and challenges |
|---|---|---|
| Binance aggregate trades | 12,671,825 messages for BTCUSDT and ETHUSDT on Oct 9–10, 2025 | Public daily ZIPs with SHA-256 checksum files. Each message represents one or more executions. Timestamp normalization preserves microsecond ordering. |
| Binance one-minute spot candles | 48,960 rows from Sep 25 through Oct 11, 2025 UTC | Public daily ZIPs. Candles support training, calibration, and an independent check on reconstructed minute totals. |
| Coinbase Advanced Trade | BTC-USD and ETH-USD public `market_trades` and heartbeat subscriptions | Measured 9,409 update trades in a 220-second capture (42.8 trades/s average). No credential is needed for these channels. Reconnects use backoff. Gaps can still occur because the capture does not backfill disconnects. |

Archive source and schema are at [Binance Public Data](https://github.com/binance/binance-public-data). WebSocket payloads and channel behavior are documented in the [Coinbase developer docs](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels). Data is obtained through public market-data channels for coursework. Exchange terms apply. Raw records are downloaded at run time and omitted from this handoff.

The implemented scope covers one stress event and two pairs. Real-time Spark processing is the big-data criterion. The project runs Spark locally. The live and historical streaming tests use MongoDB Community. The full historical replay and its search index were also verified on a free MongoDB Atlas cluster. GKE/GCS, long-horizon backfills, March 2020 and May 2022 replays, regime-specific training, and the Claude MCP integration are outside the verified scope. Isolation Forest is the AI step. Live USD trades are screened against older Binance USDT data as a reference experiment. Native prices remain in their quoted currencies. No venue-lag, price-equivalence, or cross-venue alert-quality claim is made.

## Dashboard demo

[Open Crypto Market Pulse on Streamlit Community Cloud](https://crypto-market-pulse-kely.streamlit.app/). The public dashboard loads the bundled two-day historical snapshot and verified evidence tables. The continuously updating Coinbase demo runs locally with the collector, Spark and MongoDB described below.

## Run

Python 3.11–3.12, Java 17 or 21, and Docker with Compose (or a local MongoDB server). Allow roughly 3 GB of disk for archives, intermediate data and replay files. Use a machine with about 8 GB of RAM for the Spark replay. Run in the repository root.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
docker compose up -d --wait
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS='--master local[4] --driver-memory 3g pyspark-shell'
python -m pulse.ingest
python -m pulse.batch
python -m pulse.model
python -m pulse.store
python -m streamlit run app.py
```

For Atlas, set `MONGO_URI` in your local environment before launching the Mongo writer, stream and app. Use your existing free-tier deployment, allow your client IP and provide a database user scoped to `crypto_market_pulse`. For optional Atlas Search, create the `alerts` index on `windows` using `sql/atlas_search.json` and run the supplied search aggregation. After the index is queryable, run `python -m pulse.verify_atlas_search` to compare search results with a normal MongoDB filter. Store secrets outside project files and screen recordings.

Replay a 17-minute event excerpt with the streaming engine:

```bash
python -m pulse.feed replay
python -m pulse.stream replay
python -m pulse.verify_stream replay
```

For the live stream, run these in two separate terminals with the same environment.

```bash
python -m pulse.stream live
python -m pulse.feed live
```

Open [the local dashboard](http://localhost:8501), choose **MongoDB monitor**, and select the Coinbase source. The view refreshes every 10 seconds and shows the latest finalized window in UTC. Leave **Alerts only** off during the demo so ordinary windows are visible. Start the collector at least three minutes before showing this view. One-minute event-time windows finalize after a two-minute watermark plus processing time. A finite input leaves the most recent windows open. Disconnects stop watermark progress until new trades arrive. Keep the checkpoint and inbox together for restart. Point `PULSE_STREAM_ROOT` at an empty directory for an independent rerun. Stop local infrastructure with `docker compose down` when finished.

The notebook includes saved plots and tables for review on GitHub. To rerun it after generating local data, install `jupyterlab matplotlib` and open `notebooks/eda.ipynb`. The standalone presentation and evidence tables are included.

## Design and validation

- Spark uses a typed schema, drops invalid records, deduplicates aggregate IDs per pair and date, normalizes millisecond and microsecond archive timestamps, and uses the timestamp with trade ID as the open/close tie breaker. It writes compact Parquet partitioned by pair and date. Exact raw execution counts use inclusive first/last IDs.
- DuckDB profiles quality, tails, and time-of-day patterns. It uses partition pruning on independent source reconciliation and a range window for rolling 15-minute activity. A full outer join checks every tick-derived minute against exchange candles for presence, volume, trade count, and open/close prices. Daily tick volume is also computed in DuckDB over Spark Parquet and independently with MongoDB MQL over served documents.
- Training uses Sep 25–Oct 6 only. Features are one-minute base volume, execution count, and absolute log return. Log-transform and standardize against pair × UTC hour × weekday/weekend statistics. Per-pair 99.5th percentile thresholds come from Oct 7–9. A combined alert requires both an upper-tail contextual z-score and Isolation Forest. October 10 is outside both fitting and threshold selection; October 9 checks tick/candle parity on a calibration day.
- The stream uses atomic file drops, stable IDs, checkpointing and event-time deduplication. MongoDB upserts by source, pair, and minute and indexes the UI's query dimensions. Explanations render facts from the score document. The source field separates production-feed screening from historical test runs.
- To scale past a single host, replace the local landing path with durable distributed storage, use GCS object prefixes or a message broker for live ingestion, and run Spark on a cluster with partition sizing tuned to pair/date skew. Compact small files, place checkpoints on durable storage, and monitor lag, reconnects, and late drops. This workspace run used a local JVM and driver-side model fitting on minute features.

## Findings

| Measure | BTCUSDT | ETHUSDT |
|---|---:|---:|
| Oct 9 combined alerts (1,440 windows per pair) | 4 | 4 |
| Oct 10 combined alerts (1,440 windows per pair) | 154 | 131 |
| Worst downward minute | −4.56% at 21:19 UTC | −3.76% at 21:16 UTC |
| First combined alert within the prior hour | 20:50 UTC | 20:50 UTC |
| Difference between event-time labels | 29 min | 26 min |

The 20:50 windows measure unusual activity before the worst downward minute. These differences use minute start labels and do not subtract finalization or processing delay. They are retrospective. The event-day frequency and calibrated day frequency describe the observed workload, with no ground-truth estimate of false alarms or forward warning reliability.

All 5,760 reconstructed minutes matched exchange candles. The four daily DuckDB SQL groups agreed with both local MongoDB and hosted Atlas MQL results. The workspace could not resolve the Atlas driver endpoint, so the hosted verification used an extended JSON import of the scored replay windows and the Atlas Data Explorer aggregation editor. `sql/atlas_daily_volume.json` contains the executed query. The hosted `alerts` Search index returned the same 20 BTC downward alert timestamps as the ordinary Atlas MQL filter. See `output/atlas_volume_check.json`, `output/atlas_search_check.json`, `output/reconcile.csv`, and `output/event.json`.

Structured Streaming finalized 28 windows in the historical excerpt, all matching the batch replay on volume, trades, return, score, and flag. In a live Coinbase smoke test, six finalized minutes were written to MongoDB. This short run checks connectivity and event-time processing. The retained live evidence includes earlier feed startup messages as well as the timed capture.

A separate 10-minute live Coinbase run on December 5 received 57,353 trade updates and wrote 16 finalized pair-minute windows across 8 nonempty Spark microbatches. Eight of those windows met the reference-screening thresholds. See `output/live_demo_10min.json` for the recorded batch counts. The latest in-flight windows on a bounded capture remain open until event time advances.
