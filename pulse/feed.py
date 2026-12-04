"""Write live Coinbase trades or event-time-ordered replay chunks without partial reads."""
import argparse
import csv
from datetime import datetime, timezone
from itertools import groupby
import json
import os
from pathlib import Path
import time
from uuid import uuid4

import websocket

PRODUCTS = {"BTC-USD": "BTCUSDT", "ETH-USD": "ETHUSDT"}
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def micros(value):
    delta = datetime.fromisoformat(value.replace("Z", "+00:00")) - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds


def drop(inbox, records, name):
    if not records:
        return
    temporary = inbox.parent / f"{name}.part"
    temporary.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in records))
    temporary.replace(inbox / f"{name}.json")


def live(inbox, seconds):
    deadline = time.monotonic() + seconds if seconds else float("inf")
    records = []
    seen = 0
    backoff = 1
    while time.monotonic() < deadline:
        socket = None
        try:
            socket = websocket.create_connection("wss://advanced-trade-ws.coinbase.com", timeout=5)
            for channel in ("heartbeats", "market_trades"):
                socket.send(json.dumps({"type": "subscribe", "channel": channel, "product_ids": list(PRODUCTS)}))
            flush_at = time.monotonic() + 5
            while time.monotonic() < deadline:
                message = json.loads(socket.recv())
                if message.get("type") == "error":
                    raise RuntimeError(message.get("message", "Coinbase subscription rejected"))
                if message.get("channel") == "market_trades":
                    for event in message["events"]:
                        if event.get("type") != "update":
                            continue
                        for trade in event["trades"]:
                            records.append(dict(pair=PRODUCTS[trade["product_id"]], ts_us=micros(trade["time"]),
                                                id=trade["trade_id"], price=float(trade["price"]),
                                                quantity=float(trade["size"]), trades=1))
                            seen += 1
                backoff = 1
                if time.monotonic() >= flush_at:
                    drop(inbox, records, f"{time.time_ns()}-{uuid4().hex}")
                    records.clear()
                    flush_at = time.monotonic() + 5
        except (OSError, websocket.WebSocketException, RuntimeError) as error:
            print(f"Coinbase connection interrupted: {error}", flush=True)
            time.sleep(min(backoff, max(0, deadline - time.monotonic())))
            backoff = min(30, backoff * 2)
        finally:
            if socket:
                socket.close()
            drop(inbox, records, f"{time.time_ns()}-{uuid4().hex}")
            records.clear()
    print(f"Coinbase update trades received: {seen}", flush=True)
    if not seen:
        raise SystemExit(1)


def replay(inbox):
    start = micros("2025-10-10T21:14:00Z")
    end = micros("2025-10-10T21:31:00Z")
    records = []
    for pair in PRODUCTS.values():
        path = Path(f"data/raw/aggTrades/{pair}/2025-10-10.csv")
        with path.open() as source:
            for row in csv.reader(source):
                if not row[0].isdigit():
                    continue
                stamp = int(row[5])
                stamp = stamp * 1000 if stamp < 10**15 else stamp
                if start <= stamp < end:
                    records.append(dict(pair=pair, ts_us=stamp, id=row[0].zfill(20), price=float(row[1]),
                                        quantity=float(row[2]), trades=int(row[4]) - int(row[3]) + 1))
    records.sort(key=lambda row: row["ts_us"])
    for minute, group in groupby(records, key=lambda row: row["ts_us"] // 60000000):
        drop(inbox, list(group), str(minute))
        time.sleep(.02)
    print(f"Staged {len(records):,} real aggregate trade messages")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("live", "replay"))
    parser.add_argument("--seconds", type=int, default=0)
    args = parser.parse_args()
    inbox = Path(os.environ.get("PULSE_STREAM_ROOT", "data/stream")) / args.mode / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    replay(inbox) if args.mode == "replay" else live(inbox, args.seconds)


if __name__ == "__main__":
    main()
