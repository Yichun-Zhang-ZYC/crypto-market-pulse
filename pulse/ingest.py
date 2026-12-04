"""Download and verify immutable Binance daily archives."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
from pathlib import Path
import time
from urllib.request import urlopen
from zipfile import ZipFile

ROOT = "https://data.binance.vision/data/spot/daily"
PAIRS = ("BTCUSDT", "ETHUSDT")
START = dt.date(2025, 9, 25)
END = dt.date(2025, 10, 11)
TICK_DAYS = ("2025-10-09", "2025-10-10")


def fetch(job):
    pair, day, kind = job
    suffix = "-1m" if kind == "klines" else ""
    stem = f"{pair}{suffix}-{kind}-{day}" if not suffix else f"{pair}-1m-{day}"
    folder = f"{kind}/{pair}{'/1m' if suffix else ''}"
    url = f"{ROOT}/{folder}/{stem}.zip"
    target = Path("data/raw") / kind / pair
    target.mkdir(parents=True, exist_ok=True)
    csv = target / f"{day}.csv"
    marker = csv.with_suffix(".sha256")
    if csv.exists() and marker.exists():
        return
    archive = csv.with_suffix(".zip.part")
    for attempt in range(3):
        try:
            with urlopen(url + ".CHECKSUM", timeout=45) as response:
                expected = response.read().decode().split()[0]
            digest = hashlib.sha256()
            with urlopen(url, timeout=90) as response, archive.open("wb") as output:
                while chunk := response.read(1024 * 1024):
                    digest.update(chunk)
                    output.write(chunk)
            if digest.hexdigest() != expected:
                raise ValueError(f"Checksum mismatch for {url}")
            temporary = csv.with_suffix(".csv.part")
            with ZipFile(archive) as zipped, zipped.open(stem + ".csv") as source, temporary.open("wb") as output:
                while chunk := source.read(1024 * 1024):
                    output.write(chunk)
            temporary.replace(csv)
            marker.write_text(f"{expected}  {url}\n")
            archive.unlink()
            print(f"{pair} {kind} {day} verified", flush=True)
            return
        except (OSError, ValueError):
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--candles-only", action="store_true")
    args = parser.parse_args()
    days = [str(START + dt.timedelta(days=i)) for i in range((END - START).days + 1)]
    jobs = [(pair, day, "klines") for pair in PAIRS for day in days]
    if not args.candles_only:
        jobs = [(pair, day, "aggTrades") for pair in PAIRS for day in TICK_DAYS] + jobs
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(fetch, jobs))


if __name__ == "__main__":
    main()
