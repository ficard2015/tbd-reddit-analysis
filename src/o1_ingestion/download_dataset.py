"""
O1 - Colectarea datelor (Data acquisition)
==========================================

Downloads the "Reddit Top 2.5 Million" dataset from GitHub
(https://github.com/umbrae/reddit-top-2.5-million) into the local
*raw landing zone* (data/raw/), without modifying the files.

Steps:
  1. Download the repository archive (zip) from GitHub (streamed, with progress).
  2. Extract only data/*.csv and manifest.json into data/raw/.
  3. Validate: every subreddit listed in manifest.json has a CSV file.
  4. Write an ingestion log (data/raw/_ingestion_log.json) with file count,
     total size, missing files and the download timestamp.

Usage:
    python src/o1_ingestion/download_dataset.py            # download + extract
    python src/o1_ingestion/download_dataset.py --skip-download   # re-validate only
"""

import argparse
import json
import os
import sys
import time
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

ARCHIVE_URL = "https://codeload.github.com/umbrae/reddit-top-2.5-million/zip/refs/heads/master"
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
CSV_DIR = RAW_DIR / "csv"
ARCHIVE_PATH = RAW_DIR / "reddit-top-2.5-million.zip"


def download(url: str, dest: Path) -> None:
    """Stream the archive to disk, printing progress every ~25 MB."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".part")
    req = urllib.request.Request(url, headers={"User-Agent": "tbd-student-project"})
    start, done, last_report = time.time(), 0, 0
    with urllib.request.urlopen(req) as resp, open(tmp, "wb") as out:
        while True:
            chunk = resp.read(1 << 20)
            if not chunk:
                break
            out.write(chunk)
            done += len(chunk)
            if done - last_report >= 25 << 20:
                last_report = done
                print(f"  downloaded {done / 2**20:,.0f} MB ({time.time() - start:.0f}s)")
    tmp.replace(dest)
    print(f"Download finished: {done / 2**20:,.1f} MB in {time.time() - start:.0f}s")


def extract(archive: Path) -> None:
    """Extract only the CSV files and the manifest (flattened) into data/raw/."""
    CSV_DIR.mkdir(parents=True, exist_ok=True)
    n = 0
    with zipfile.ZipFile(archive) as zf:
        for info in zf.infolist():
            parts = Path(info.filename).parts  # e.g. ('reddit-top-2.5-million-master', 'data', 'x.csv')
            if len(parts) == 3 and parts[1] == "data" and parts[2].endswith(".csv"):
                target = CSV_DIR / parts[2]
            elif len(parts) == 2 and parts[1] == "manifest.json":
                target = RAW_DIR / "manifest.json"
            else:
                continue
            with zf.open(info) as src, open(target, "wb") as dst:
                dst.write(src.read())
            n += 1
    print(f"Extracted {n} files into {RAW_DIR}")


def subreddit_from_uri(uri: str) -> str:
    # "http://www.reddit.com/r/funny/" -> "funny"
    return uri.rstrip("/").split("/r/")[-1]


def validate() -> dict:
    """Compare the manifest against the extracted CSV files and build the log."""
    manifest = json.loads((RAW_DIR / "manifest.json").read_text(encoding="utf-8"))
    expected = {subreddit_from_uri(m["uri"]) for m in manifest}
    csv_files = sorted(CSV_DIR.glob("*.csv"))
    present = {f.stem for f in csv_files}
    # Subreddit names are case-insensitive on reddit; compare in lower case.
    present_lc = {p.lower() for p in present}
    missing = sorted(s for s in expected if s.lower() not in present_lc)
    extra = sorted(p for p in present if p.lower() not in {e.lower() for e in expected})
    empty = sorted(f.name for f in csv_files if f.stat().st_size == 0)

    log = {
        "source": ARCHIVE_URL,
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "manifest_subreddits": len(expected),
        "csv_files": len(csv_files),
        "total_csv_bytes": sum(f.stat().st_size for f in csv_files),
        # Known: /r/AmISexy is listed in the manifest but has no CSV in the source repo.
        "missing_csv_files": missing,
        "not_in_manifest": extra,
        "empty_files": empty,
    }
    (RAW_DIR / "_ingestion_log.json").write_text(json.dumps(log, indent=2), encoding="utf-8")
    return log


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--skip-download", action="store_true", help="only re-validate existing raw files")
    ap.add_argument("--keep-zip", action="store_true", help="keep the downloaded archive")
    args = ap.parse_args()

    if not args.skip_download:
        if not ARCHIVE_PATH.exists():
            print(f"Downloading {ARCHIVE_URL}")
            download(ARCHIVE_URL, ARCHIVE_PATH)
        extract(ARCHIVE_PATH)
        if not args.keep_zip:
            os.remove(ARCHIVE_PATH)

    log = validate()
    print(json.dumps({k: (v if not isinstance(v, list) else f"{len(v)} items") for k, v in log.items()}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
