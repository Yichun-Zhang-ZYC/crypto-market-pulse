"""Streamlit market surveillance demo."""
from pathlib import Path

import altair as alt
import pandas as pd
from pymongo.errors import PyMongoError
import streamlit as st

from pulse.store import database

OUT = Path("output")
st.set_page_config(page_title="Crypto Market Pulse", page_icon="◈", layout="wide")
st.title("Crypto Market Pulse")
st.caption("Market surveillance · BTC and ETH · UTC")
history, monitor, checks = st.tabs(["Historical replay", "MongoDB monitor", "Validation"])


@st.cache_data
def results():
    return pd.read_csv(OUT / "replay.csv", parse_dates=["time"])


with history:
    if not (OUT / "replay.csv").exists():
        st.info("Generate the replay with python -m pulse.model.")
    else:
        pair = st.selectbox("Pair", ["BTCUSDT", "ETHUSDT"])
        date = st.selectbox("UTC date", ["2025-10-10", "2025-10-09"])
        focus = st.checkbox("Zoom to 20:30–22:30 UTC", value=True)
        frame = results().query("pair == @pair and date == @date")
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

with monitor:
    source = st.selectbox("Feed", ["Coinbase live / Binance reference", "Binance Spark stream replay", "Binance tick replay"])
    market = st.selectbox("Market", ["All", "BTCUSDT", "ETHUSDT"])
    only = st.checkbox("Alerts only", True)
    st.button("Refresh feed")
    conditions = {"source": source}
    if only:
        conditions["alert"] = True
    if market != "All":
        conditions["pair"] = market
    try:
        docs = list(database().windows.find(conditions, {"_id": 0, "source": 0, "date": 0})
                    .sort("time", -1).limit(100))
    except PyMongoError:
        docs = []
        st.info("MongoDB is unavailable. Start the local server or configure the Atlas connection in your environment.")
    if docs:
        st.dataframe(docs, hide_index=True, use_container_width=True)
    else:
        st.caption("No documents match this selection.")

with checks:
    for title, filename in [("Exchange candle reconciliation", "reconcile.csv"), ("Detector comparison", "evaluation.csv"),
                            ("Tick quality", "tick_profile.csv")]:
        st.subheader(title)
        if (OUT / filename).exists():
            st.dataframe(pd.read_csv(OUT / filename), hide_index=True, use_container_width=True)
    if (OUT / "sql_mql_check.json").exists():
        st.subheader("Daily totals computed independently with SQL and MQL")
        st.dataframe(pd.read_json(OUT / "sql_mql_check.json"), hide_index=True, use_container_width=True)
