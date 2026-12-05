"""Streamlit market surveillance demo."""
import json
import os
from pathlib import Path

import altair as alt
import pandas as pd
from pymongo.errors import PyMongoError
import streamlit as st

from pulse.store import database

OUT = Path(__file__).resolve().parent / "output"
REPLAY = OUT / "replay.csv"
if not REPLAY.exists():
    REPLAY = OUT / "demo_replay.csv.gz"
st.set_page_config(page_title="Crypto Market Pulse", page_icon="◈", layout="wide")
st.title("Crypto Market Pulse")
st.caption("Market surveillance · BTC and ETH · UTC")
history, monitor, checks = st.tabs(["Historical replay", "MongoDB monitor", "Validation"])


@st.cache_data
def results(path, modified):
    return pd.read_csv(path, parse_dates=["time"])


with history:
    if not REPLAY.exists():
        st.info("Generate the replay with python -m pulse.model.")
    else:
        pair = st.selectbox("Pair", ["BTCUSDT", "ETHUSDT"])
        date = st.selectbox("UTC date", ["2025-10-10", "2025-10-09"])
        focus = st.checkbox("Zoom to 20:30–22:30 UTC", value=True)
        if REPLAY.suffix == ".gz":
            st.caption("Historical snapshot from October 2025")
        frame = results(REPLAY, REPLAY.stat().st_mtime_ns).query("pair == @pair and date == @date")
        frame = frame[frame.time.dt.hour.between(20, 22) & (
            (frame.time.dt.hour != 20) | (frame.time.dt.minute >= 30)) & (
            (frame.time.dt.hour != 22) | (frame.time.dt.minute <= 30))] if focus else frame
        flagged = frame[frame.alert]
        k1, k2, k3 = st.columns(3)
        k1.metric("Flagged minutes", len(flagged))
        k2.metric("Largest minute drop", f"{frame.return_pct.min():.2f}%")
        k3.metric("Peak base volume / minute", f"{frame.volume.max():,.1f}")
        for field, y_title in [("close", "Price (USDT)"), ("volume", "Base units / minute")]:
            base = alt.Chart(frame).encode(x=alt.X("time:T", title="UTC", scale=alt.Scale(type="utc"), axis=alt.Axis(format="%H:%M")),
                                          y=alt.Y(f"{field}:Q", title=y_title, scale=alt.Scale(zero=field == "volume")),
                                          tooltip=["time:T", "close:Q", "volume:Q", "return_pct:Q", "model_score:Q"])
            chart = base.mark_line(color="#16869a") + base.transform_filter(alt.datum.alert).mark_circle(color="#d45e3a", size=52)
            st.altair_chart(chart, use_container_width=True)
        st.dataframe(flagged[["time", "return_pct", "volume", "trades", "z_volume", "model_score"]],
                     hide_index=True, use_container_width=True)

@st.fragment(run_every="10s")
def monitor_feed(source, market, only):
    scope = {"source": source}
    if market != "All":
        scope["pair"] = market
    conditions = {**scope, "alert": True} if only else scope
    try:
        db = database()
        with db.client:
            latest = db.windows.find_one(scope, {"_id": 0, "time": 1}, sort=[("time", -1)])
            docs = list(db.windows.find(conditions, {"_id": 0, "source": 0, "date": 0})
                        .sort("time", -1).limit(100))
    except PyMongoError:
        st.info("MongoDB is unavailable. Start the local server or configure Atlas.")
        return
    st.caption("Refreshes every 10 seconds · Last checked " + pd.Timestamp.now(tz="UTC").strftime("%H:%M:%S UTC"))
    if latest:
        moment = pd.Timestamp(latest["time"])
        st.metric("Latest finalized window start", moment.strftime("%Y-%m-%d %H:%M UTC"))
        if source.startswith("Coinbase"):
            seconds = (pd.Timestamp.now(tz="UTC") - moment).total_seconds()
            if seconds > 300:
                st.warning("The latest live window is over five minutes old. Check the feed and Spark job.")
    if docs:
        st.dataframe(docs, hide_index=True, use_container_width=True)
    else:
        st.caption("No documents match this selection.")


with monitor:
    source = st.selectbox("Feed", ["Coinbase live / Binance reference", "Binance Spark stream replay", "Binance tick replay"])
    market = st.selectbox("Market", ["All", "BTCUSDT", "ETHUSDT"])
    only = st.checkbox("Alerts only", value=False)
    if REPLAY.suffix == ".gz" and not os.environ.get("MONGO_URI"):
        st.info("This deployment shows historical replay. The Coinbase monitor runs with the local Spark and MongoDB pipeline.")
    else:
        monitor_feed(source, market, only)

with checks:
    for title, filename in [("Exchange candle reconciliation", "reconcile.csv"), ("Detector comparison", "evaluation.csv"),
                            ("Tick quality", "tick_profile.csv")]:
        st.subheader(title)
        if (OUT / filename).exists():
            st.dataframe(pd.read_csv(OUT / filename), hide_index=True, use_container_width=True)
    if (OUT / "sql_mql_check.json").exists():
        st.subheader("Daily totals computed independently with SQL and MQL")
        st.dataframe(pd.read_json(OUT / "sql_mql_check.json"), hide_index=True, use_container_width=True)

    if (OUT / "atlas_volume_check.json").exists():
        st.subheader("Hosted Atlas replay check")
        evidence = json.loads((OUT / "atlas_volume_check.json").read_text())
        st.dataframe(evidence["checks"], hide_index=True, use_container_width=True)
