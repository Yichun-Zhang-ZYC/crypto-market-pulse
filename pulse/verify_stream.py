"""Compare independently computed streaming windows with the full batch replay."""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from pulse.store import database


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("source", choices=("replay", "live"))
    args = parser.parse_args()
    source = {"replay": "Binance Spark stream replay", "live": "Coinbase live / Binance reference"}[args.source]
    frame = pd.DataFrame(database().windows.find({"source": source}))
    if frame.empty:
        raise RuntimeError(f"No finalized windows for {source}")
    report = dict(source=source, windows=len(frame), alerts=int(frame.alert.sum()),
                  first=str(frame.time.min()), last=str(frame.time.max()))
    if args.source == "replay":
        baseline = pd.read_csv("output/replay.csv", parse_dates=["time"])
        merged = frame.merge(baseline, on=["pair", "time"], validate="1:1", suffixes=("_stream", "_batch"))
        assert len(merged) == len(frame)
        for field in ("volume", "trades", "return_pct", "model_score"):
            assert np.allclose(merged[f"{field}_stream"], merged[f"{field}_batch"], rtol=1e-9, atol=1e-9), field
        assert merged.alert_stream.eq(merged.alert_batch).all()
        report["all_finalized_windows_match_batch"] = True
    Path(f"output/{args.source}_stream_check.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
