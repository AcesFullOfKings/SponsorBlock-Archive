#!/usr/bin/env python3
"""
Daily SponsorBlock incremental scrape.
Run via launchd at 3am.

Publishes to WhiteBox only if the scrape succeeded AND the newest stored
message is less than MAX_AGE_DAYS old. Otherwise the existing published copy
is left alone and this script exits non-zero.

    python3 daily_scrape.py               # scrape, check, publish
    python3 daily_scrape.py --check-only  # only run the freshness check
"""
import logging, os, sqlite3, subprocess, sys, time
from pathlib import Path

PROJECT_DIR = Path(__file__).parent.absolute()
LOG_PATH = PROJECT_DIR / "daily_scrape.log"
DB_PATH = PROJECT_DIR / "sponsorblock.db"
PYTHON = "/Library/Frameworks/Python.framework/Versions/3.10/bin/python3"
MAX_AGE_DAYS = 2

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(str(LOG_PATH)), logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("daily_scrape")


def newest_message_age_days() -> float:
    """Age in days of the newest stored message (read-only connection)."""
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    try:
        newest = conn.execute("SELECT MAX(timestamp) FROM messages").fetchone()[0]
    finally:
        conn.close()
    if not newest:
        return float("inf")
    return (time.time() - int(newest)) / 86400


def check_fresh() -> bool:
    age = newest_message_age_days()
    if age > MAX_AGE_DAYS:
        log.error(f"Newest stored message is {age:.1f} days old (limit {MAX_AGE_DAYS}) — data is stale")
        return False
    log.info(f"Newest stored message is {age:.1f} days old — OK")
    return True


def tail(text: str, n: int) -> list[str]:
    return (text or "").strip().splitlines()[-n:]


def main():
    if "--check-only" in sys.argv:
        sys.exit(0 if check_fresh() else 3)

    log.info("=== Scrape starting ===")
    os.chdir(str(PROJECT_DIR))
    # The scraper writes its own full log to scraper.log; only its tail is kept here.
    result = subprocess.run([PYTHON, "scraper.py", "scrape"], capture_output=True, text=True)
    if result.returncode != 0:
        for line in tail(result.stderr, 40):
            log.error(f"  {line}")
        log.error(f"Scraper failed (exit {result.returncode}) — NOT publishing; see scraper.log")
        sys.exit(result.returncode)
    for line in tail(result.stderr, 3):
        log.info(f"  {line}")
    log.info("=== Scrape complete ===")

    if not check_fresh():
        log.error("NOT publishing a stale database")
        sys.exit(3)

    log.info("=== Publishing to WhiteBox ===")
    pub = subprocess.run([PYTHON, "daily_publish.py"], capture_output=True, text=True, timeout=1800)
    for line in tail(pub.stdout, 20):
        log.info(f"  {line}")
    for line in tail(pub.stderr, 20):
        log.warning(f"  {line}")
    if pub.returncode != 0:
        log.error(f"Publish failed (exit {pub.returncode})")
        sys.exit(pub.returncode)
    log.info("=== All done ===")


if __name__ == "__main__":
    main()
