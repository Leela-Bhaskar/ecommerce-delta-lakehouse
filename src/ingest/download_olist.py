"""
Download the Olist Brazilian E-Commerce dataset to local disk.

WHY THIS RUNS LOCALLY AND NOT IN A DATABRICKS NOTEBOOK
------------------------------------------------------
Databricks Free Edition blocks outbound internet except for an allowlist of
trusted domains. A notebook cannot reach HuggingFace, so it cannot download
this data itself. The pipeline is therefore split:

    this machine  ->  download raw CSV  ->  upload to a Databricks Volume
    Databricks    ->  read from Volume  ->  Bronze -> Silver -> Gold

That is not a workaround for a limitation; it is how most real platforms are
built. Ingestion sits outside the processing cluster.

WHY WE KEEP THE RAW CSV UNCHANGED
---------------------------------
Bronze must be a faithful copy of what the source gave us. If we converted to
Parquet here, pandas would guess the column types on this machine, outside
Spark, and Bronze would already contain someone else's assumptions. Anything
pandas guessed wrong would be invisible later. So we move bytes, nothing else.

REPRODUCIBILITY
---------------
Every downloaded file is hashed (SHA-256) and recorded in a manifest. Anyone
cloning this repo can verify they have byte-identical data. That is what makes
a data project reproducible rather than "it worked on my laptop".

Usage:
    python src/ingest/download_olist.py
    python src/ingest/download_olist.py --verify-only
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

BASE_URL = (
    "https://huggingface.co/datasets/"
    "aviahYadler/Olist_Ecommerce_Dataset/resolve/main"
)

# Expected sizes verified 2026-08-26. A mismatch means the upstream mirror
# changed -- which we want to know about loudly, not discover in Silver.
FILES: dict[str, int] = {
    "olist_customers_dataset.csv": 9_033_957,
    "olist_geolocation_dataset.csv": 61_273_883,
    "olist_order_items_dataset.csv": 15_438_671,
    "olist_order_payments_dataset.csv": 5_777_138,
    "olist_order_reviews_dataset.csv": 14_451_670,
    "olist_orders_dataset.csv": 17_654_914,
    "olist_products_dataset.csv": 2_379_446,
    "olist_sellers_dataset.csv": 174_703,
    "product_category_name_translation.csv": None,  # small lookup, size not pinned
}

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "olist"
MANIFEST = PROJECT_ROOT / "data" / "raw" / "manifest.json"

CHUNK = 1 << 16
MAX_RETRIES = 3
USER_AGENT = "EcomLakehouse-ingest/1.0"


def sha256_of(path: Path) -> str:
    """Hash a file in chunks so a large file never loads fully into memory."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(CHUNK), b""):
            digest.update(block)
    return digest.hexdigest()


def human(size: int) -> str:
    value = float(size)
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            return f"{value:.1f}{unit}"
        value /= 1024
    return f"{value:.1f}GB"


def download_one(filename: str, destination: Path) -> tuple[bool, str]:
    """Fetch a single file, retrying with backoff. Returns (ok, message)."""
    url = f"{BASE_URL}/{filename}"

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            request = Request(url, headers={"User-Agent": USER_AGENT})
            # Write to a .part file first. If the download dies halfway we are
            # left with an obvious partial file, never a truncated CSV that
            # looks complete and silently loses rows downstream.
            partial = destination.with_suffix(destination.suffix + ".part")

            with urlopen(request, timeout=120) as response, partial.open("wb") as out:
                while True:
                    block = response.read(CHUNK)
                    if not block:
                        break
                    out.write(block)

            partial.replace(destination)
            return True, "downloaded"

        except (HTTPError, URLError, TimeoutError) as exc:
            if attempt == MAX_RETRIES:
                return False, f"failed after {MAX_RETRIES} attempts: {exc}"
            wait = 2 ** attempt
            print(f"      attempt {attempt} failed ({exc}); retrying in {wait}s")
            time.sleep(wait)

    return False, "unreachable"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="re-hash existing files and check them against the manifest",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="re-download even if the file already exists",
    )
    args = parser.parse_args()

    RAW_DIR.mkdir(parents=True, exist_ok=True)

    if args.verify_only:
        return verify_against_manifest()

    print(f"Downloading Olist dataset -> {RAW_DIR}")
    print(f"Source: {BASE_URL}\n")

    records: list[dict] = []
    failures = 0

    for filename, expected_size in FILES.items():
        target = RAW_DIR / filename

        if target.exists() and not args.force:
            print(f"  [skip] {filename}  (already present, {human(target.stat().st_size)})")
        else:
            print(f"  [get ] {filename}")
            ok, message = download_one(filename, target)
            if not ok:
                print(f"      ERROR: {message}")
                failures += 1
                continue

        actual_size = target.stat().st_size

        # A size mismatch is a hard stop. Silently accepting a changed upstream
        # file is how a pipeline starts producing quietly wrong numbers.
        size_ok = expected_size is None or actual_size == expected_size
        if not size_ok:
            print(
                f"      WARNING: expected {expected_size} bytes, got {actual_size}. "
                "Upstream mirror may have changed -- do not proceed to Bronze "
                "until this is understood."
            )
            failures += 1

        checksum = sha256_of(target)
        records.append(
            {
                "file": filename,
                "bytes": actual_size,
                "sha256": checksum,
                "size_matches_expected": size_ok,
            }
        )
        print(f"      {human(actual_size)}  sha256={checksum[:16]}...")

    manifest = {
        "dataset": "Olist Brazilian E-Commerce Public Dataset",
        "source_url": BASE_URL,
        "license": "CC BY-NC-SA 4.0",
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "file_count": len(records),
        "total_bytes": sum(r["bytes"] for r in records),
        "files": records,
    }
    MANIFEST.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    total = manifest["total_bytes"]
    print(f"\nManifest written -> {MANIFEST}")
    print(f"{len(records)} files, {human(total)} total")

    if failures:
        print(f"\n{failures} problem(s). Resolve before running Bronze.")
        return 1

    print("\nAll files verified. Next: upload data/raw/olist/ to a Databricks Volume.")
    return 0


def verify_against_manifest() -> int:
    """Re-hash local files and compare to the recorded manifest."""
    if not MANIFEST.exists():
        print(f"No manifest at {MANIFEST}. Run without --verify-only first.")
        return 1

    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    print(f"Verifying against manifest from {manifest['downloaded_at_utc']}\n")

    mismatches = 0
    for record in manifest["files"]:
        target = RAW_DIR / record["file"]
        if not target.exists():
            print(f"  MISSING  {record['file']}")
            mismatches += 1
            continue

        actual = sha256_of(target)
        if actual != record["sha256"]:
            print(f"  CHANGED  {record['file']}")
            mismatches += 1
        else:
            print(f"  ok       {record['file']}")

    print(f"\n{'FAILED' if mismatches else 'PASSED'}: {mismatches} mismatch(es)")
    return 1 if mismatches else 0


if __name__ == "__main__":
    sys.exit(main())
