#!/usr/bin/env python3
"""
Publish the current SponsorBlock DB to the WhiteBox public files folder.
Copied via the Pi (PUBLISH_HOST in secrets.py), which has the WhiteBox CIFS mount.

Steps: consistent SQLite snapshot -> upload as .partial -> verify size and
sha256 on the Pi -> rename into place -> only then remove older
SponsorBlock_discord_*.db files. Nothing else in the folder is touched.

Usage:
    python3 daily_publish.py                    # publish with today's date
    python3 daily_publish.py --date 2026-07-30  # override date
    python3 daily_publish.py --dry-run          # snapshot + hash only, no Pi access
"""

import argparse
import hashlib
import logging
import shlex
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_DIR = Path(__file__).parent.absolute()
DB_PATH = PROJECT_DIR / "sponsorblock.db"
SNAPSHOT_PATH = PROJECT_DIR / "temp" / "publish_snapshot.db"
LOG_PATH = PROJECT_DIR / "daily_publish.log"

from config import PUBLISH_DIR as REMOTE_DIR

try:
    from secrets import PUBLISH_HOST as PI_HOST  # "user@host", kept out of git
except ImportError:
    PI_HOST = None

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(str(LOG_PATH)), logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("daily_publish")


def run(cmd: list[str], timeout: int = 900) -> subprocess.CompletedProcess:
    log.info(f"$ {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    for line in (result.stdout or "").strip().splitlines():
        log.info(f"  {line}")
    for line in (result.stderr or "").strip().splitlines():
        log.warning(f"  {line}")
    if result.returncode != 0:
        log.error(f"Command failed (exit {result.returncode})")
        sys.exit(result.returncode)
    return result


def ssh(remote_cmd: str, timeout: int = 900) -> subprocess.CompletedProcess:
    return run(["ssh", PI_HOST, remote_cmd], timeout=timeout)


def make_snapshot() -> tuple[int, str]:
    """Consistent copy of the live DB (includes any WAL content). Returns (size, sha256)."""
    SNAPSHOT_PATH.parent.mkdir(parents=True, exist_ok=True)
    if SNAPSHOT_PATH.exists():
        SNAPSHOT_PATH.unlink()
    src = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    dst = sqlite3.connect(str(SNAPSHOT_PATH))
    try:
        src.backup(dst)
        dst.execute("PRAGMA journal_mode=DELETE")
    finally:
        dst.close()
        src.close()
    h = hashlib.sha256()
    with open(SNAPSHOT_PATH, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return SNAPSHOT_PATH.stat().st_size, h.hexdigest()


def main():
    parser = argparse.ArgumentParser(description="Publish DB to WhiteBox")
    parser.add_argument("--date", help="Date string for filename (default: today UTC)")
    parser.add_argument("--dry-run", action="store_true", help="Snapshot and hash only; do not contact the Pi")
    args = parser.parse_args()

    today = args.date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    dest_filename = f"SponsorBlock_discord_{today}.db"
    remote_final = f"{REMOTE_DIR}/{dest_filename}"
    remote_partial = f"{remote_final}.partial"   # does not match SponsorBlock_discord_*.db

    log.info(f"=== Publishing {dest_filename} ===")
    if not DB_PATH.exists():
        log.error(f"DB not found: {DB_PATH}")
        sys.exit(1)
    if not PI_HOST and not args.dry_run:
        log.error("PUBLISH_HOST is not set in secrets.py")
        sys.exit(1)

    size, digest = make_snapshot()
    log.info(f"Snapshot {size / 1024 / 1024:.0f} MB, sha256 {digest}")

    try:
        if args.dry_run:
            log.info(f"Dry run: would upload to {PI_HOST}:{remote_partial}, verify, rename to "
                     f"{dest_filename}, then remove other SponsorBlock_discord_*.db files")
            return

        # 1. Upload under a temporary name
        run(["scp", str(SNAPSHOT_PATH), f"{PI_HOST}:{remote_partial}"])

        # 2. Verify size and checksum on the Pi before anything is removed
        out = ssh(f"stat -c %s {shlex.quote(remote_partial)} && "
                  f"sha256sum {shlex.quote(remote_partial)}").stdout.split()
        remote_size, remote_digest = int(out[0]), out[1]
        if remote_size != size or remote_digest != digest:
            log.error(f"Verification FAILED: remote {remote_size} B {remote_digest}, "
                      f"local {size} B {digest}. Old copies left in place.")
            sys.exit(4)
        log.info("Remote copy verified (size + sha256)")

        # 3. Move into place, then remove only older SponsorBlock_discord_*.db files
        ssh(f"mv -f {shlex.quote(remote_partial)} {shlex.quote(remote_final)}")
        cleanup = (
            f"cd {shlex.quote(REMOTE_DIR)} && "
            f"for f in SponsorBlock_discord_*.db; do "
            f"  [ -f \"$f\" ] && [ \"$f\" != {shlex.quote(dest_filename)} ] && rm -f -- \"$f\"; "
            f"done; ls -l {shlex.quote(dest_filename)}"
        )
        ssh(cleanup)
        log.info(f"=== Published as {dest_filename} ===")
    finally:
        SNAPSHOT_PATH.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
