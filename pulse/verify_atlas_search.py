"""Check the optional hosted Atlas Search index against a normal MongoDB query."""
import argparse
import json
from pathlib import Path

from pulse.store import database


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--create-index", action="store_true")
    args = parser.parse_args()
    db = database()
    windows = db.windows
    if args.create_index:
        from pymongo.operations import SearchIndexModel
        definition = json.loads(Path("sql/atlas_search.json").read_text())
        windows.create_search_index(SearchIndexModel(definition=definition, name="alerts"))
        print("Index requested. Wait until Atlas reports it as queryable, then rerun without --create-index.")
        return
    indexes = list(windows.list_search_indexes("alerts"))
    if not indexes or not indexes[0].get("queryable"):
        raise SystemExit("Atlas Search index 'alerts' is not queryable.")
    pipeline = json.loads(Path("sql/atlas_search_example.json").read_text())
    pipeline[0]["$search"]["compound"]["filter"].append(
        {"equals": {"path": "source", "value": "Binance tick replay"}})
    rows = list(windows.aggregate(pipeline))
    expected = list(windows.find({"source": "Binance tick replay", "pair": "BTCUSDT", "alert": True,
                                  "return_pct": {"$lt": 0}}, {"_id": 0, "time": 1}).sort("time", -1).limit(20))
    if not rows or [r["time"] for r in rows] != [r["time"] for r in expected]:
        raise SystemExit("Atlas Search returned unexpected records or indexing is incomplete.")
    print(f"Atlas Search and MongoDB filter agree on {len(rows)} alert timestamps.")


if __name__ == "__main__":
    main()
