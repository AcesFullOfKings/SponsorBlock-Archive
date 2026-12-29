#!/usr/bin/env python3
"""
SponsorBlock Full Server Discord Scraper

Scrapes all channels from the SponsorBlock Discord server using DiscordChatExporter,
stores messages and reactions in a SQLite database for analysis.

Usage:
    python scraper.py discover                     # List all server channels
    python scraper.py status                       # Show scrape progress
    python scraper.py scrape [options]             # Run scrape (incremental by default)
    python scraper.py scrape --full                # Full historical scrape
    python scraper.py scrape --channel CHANNEL_ID  # Scrape single channel
    python scraper.py scrape --after YYYY-MM-DD    # Scrape messages after a date
    python scraper.py scrape --before YYYY-MM-DD   # Scrape messages before a date
"""

import argparse
import fcntl
import json
import logging
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from collections.abc import Generator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from dateutil import parser as dateutil_parser

from config import (
    BATCH_SIZE,
    CAPTURE_REACTIONS,
    CAPTURE_TAGS,
    CHANNEL_DELAY,
    CHUNK_DELAY,
    DCE_BINARY,
    DB_PATH,
    EXCLUDE_CHANNEL_IDS,
    EXPORT_DIR,
    GUILD_ID,
    JITTER_FRAC,
    LOG_PATH,
    PROJECT_DIR,
    SKIP_BOTS,
    SKIP_CHANNEL_TYPES,
    TIME_WINDOW,
)
from secrets import DISCORD_TOKEN

# Discord snowflake epoch: Jan 1, 2015 00:00:00 UTC (ms)
DISCORD_EPOCH_MS = 1420070400000
# The server history in the existing database begins in 2019; full re-scrapes
# must reach that point rather than silently beginning in 2020.
HISTORY_START_TS = 1546300800  # 2019-01-01 00:00:00 UTC

# Runtime set of channel IDs to skip (seeded from config, extended dynamically on 403)
BLOCKED_CHANNEL_IDS: set[str] = set(EXCLUDE_CHANNEL_IDS)
LOCK_PATH = PROJECT_DIR / ".scraper.lock"

# Stop the whole run after this many channels in a row fail (bad token, DCE
# broken, Discord outage...): retrying every channel would only add traffic.
MAX_CONSECUTIVE_CHANNEL_FAILURES = 3


class DCEExportError(Exception):
    """A DCE export did not produce usable output. The cursor must not advance."""


class ContentIntentError(Exception):
    """Discord is withholding message content (bot token without the
    MESSAGE_CONTENT privileged intent). Fatal for the whole run: storing these
    messages would only add rows with blank text."""


# Message types that normally carry text. System messages (joins, pins,
# thread-created...) are legitimately empty and are ignored by the blank check.
TEXT_MESSAGE_TYPES = {"Default", "Reply"}


def looks_content_stripped(messages: list[dict]) -> bool:
    """True if every ordinary message in the batch has no text, attachments,
    embeds or stickers: what Discord returns without the content intent."""
    normal = [m for m in messages if m.get("type") in TEXT_MESSAGE_TYPES]
    if not normal:
        return False
    return all(not (m.get("content") or "").strip()
               and not m.get("attachment_count")
               and not m.get("embed_count")
               and not m.get("sticker_count")
               for m in normal)


def dce_env() -> dict[str, str]:
    """Environment for DCE runs. The token goes in DISCORD_TOKEN (which DCE reads)
    instead of argv, so it is not visible in `ps` and never appears in a logged
    command line or exception message."""
    env = os.environ.copy()
    env["DISCORD_TOKEN"] = DISCORD_TOKEN
    return env


def summarise_stderr(stderr: str, max_lines: int = 12) -> str:
    """DCE stderr without .NET stack-trace frames, trimmed for the log."""
    lines = [ln for ln in (stderr or "").splitlines()
             if ln.strip() and not ln.lstrip().startswith("at ")]
    if len(lines) > max_lines:
        lines = lines[:max_lines] + [f"... ({len(lines) - max_lines} more lines)"]
    return "\n".join(lines)

# ── Logging setup ───────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[logging.FileHandler(LOG_PATH), logging.StreamHandler(sys.stderr)],
)
log = logging.getLogger("scraper")


def acquire_scrape_lock():
    """Prevent simultaneous scrape processes from writing the SQLite database.

    The operating-system lock is automatically released after a crash or power
    loss. The file remains as a diagnostic record; its presence alone does not
    mean a scrape is running.
    """
    lock_file = open(LOCK_PATH, "a+")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_file.seek(0)
        holder = lock_file.read().strip() or "unknown process"
        log.error(f"Another scrape is already running ({holder}); refusing concurrent database access.")
        lock_file.close()
        sys.exit(2)

    lock_file.seek(0)
    lock_file.truncate()
    lock_file.write(f"pid={os.getpid()} started={datetime.now(timezone.utc).isoformat()}\n")
    lock_file.flush()
    return lock_file

# ── Database schema ─────────────────────────────────────────────────────────

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS channels (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    category    TEXT,
    type        TEXT,
    position    INTEGER
);

CREATE TABLE IF NOT EXISTS users (
    id           TEXT PRIMARY KEY,
    name         TEXT,
    global_name  TEXT,
    display_name TEXT,
    discriminator TEXT,
    is_bot       INTEGER NOT NULL DEFAULT 0,
    avatar_url   TEXT,
    first_seen   INTEGER
);

CREATE TABLE IF NOT EXISTS messages (
    id                  TEXT PRIMARY KEY,
    channel_id          TEXT NOT NULL REFERENCES channels(id),
    author_id           TEXT NOT NULL REFERENCES users(id),
    timestamp           INTEGER NOT NULL,
    timestamp_edited    INTEGER,
    type                TEXT,
    content             TEXT,
    tags                TEXT,           -- JSON array of tags
    reply_to_message_id TEXT,           -- nullable
    thread_id           TEXT,           -- nullable
    is_pinned           INTEGER NOT NULL DEFAULT 0,
    attachment_count    INTEGER NOT NULL DEFAULT 0,
    sticker_count       INTEGER NOT NULL DEFAULT 0,
    embed_count         INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_messages_channel ON messages(channel_id);
CREATE INDEX IF NOT EXISTS idx_messages_author  ON messages(author_id);
CREATE INDEX IF NOT EXISTS idx_messages_ts      ON messages(timestamp);

CREATE TABLE IF NOT EXISTS reactions (
    message_id  TEXT NOT NULL REFERENCES messages(id),
    emoji_name  TEXT NOT NULL,
    emoji_id    TEXT,               -- null for standard unicode emoji
    user_id     TEXT NOT NULL REFERENCES users(id),
    PRIMARY KEY (message_id, emoji_name, user_id)
);

CREATE INDEX IF NOT EXISTS idx_reactions_user  ON reactions(user_id);
CREATE INDEX IF NOT EXISTS idx_reactions_msg   ON reactions(message_id);
CREATE INDEX IF NOT EXISTS idx_reactions_emoji ON reactions(emoji_name);

CREATE TABLE IF NOT EXISTS scrape_state (
    channel_id           TEXT PRIMARY KEY REFERENCES channels(id),
    status               TEXT NOT NULL DEFAULT 'pending',  -- pending | scraping | complete | blocked
    oldest_timestamp     INTEGER,
    newest_timestamp     INTEGER,
    total_messages       INTEGER NOT NULL DEFAULT 0,
    total_reactions      INTEGER NOT NULL DEFAULT 0,
    total_batches        INTEGER NOT NULL DEFAULT 0,
    completed_batches    INTEGER NOT NULL DEFAULT 0,
    last_export_cursor   INTEGER,        -- unix ts: resume-from timestamp
    updated_at           INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS scrape_log (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id      TEXT NOT NULL REFERENCES channels(id),
    batch_num       INTEGER NOT NULL DEFAULT 0,
    window_start    INTEGER,            -- unix ts
    window_end      INTEGER,            -- unix ts
    messages_added  INTEGER NOT NULL DEFAULT 0,
    reactions_added INTEGER NOT NULL DEFAULT 0,
    duration_secs   REAL,
    error           TEXT,
    started_at      INTEGER NOT NULL,
    completed_at    INTEGER
);
"""


# ── Utility functions ───────────────────────────────────────────────────────

def parse_dce_timestamp(ts_str: str) -> int:
    """Parse an ISO-8601 timestamp from DCE JSON into a Unix timestamp."""
    if not ts_str:
        return 0
    dt = dateutil_parser.isoparse(ts_str)
    return int(dt.timestamp())


def fmt_ts(ts: int) -> str:
    """Format a Unix timestamp for DCE --after / --before arguments."""
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M")


def now_ts() -> int:
    """Current time as a Unix timestamp."""
    return int(time.time())


def jittered_delay(base: float) -> float:
    """Return a random delay between base*(1-JITTER_FRAC) and base*(1+JITTER_FRAC)."""
    low = base * (1.0 - JITTER_FRAC)
    high = base * (1.0 + JITTER_FRAC)
    return random.uniform(low, high)


# ── Tag detection ───────────────────────────────────────────────────────────

def detect_tags(msg: dict, content: str) -> list[str]:
    """Analyse a DCE message dict and return a list of tag strings."""
    tags: list[str] = []

    if msg.get("referencedMessage"):
        tags.append("reply")

    if msg.get("stickers"):
        tags.append("sticker")

    if msg.get("isPinned"):
        tags.append("pinned")

    if msg.get("thread"):
        tags.append("thread")

    attachments = msg.get("attachments") or []
    for att in attachments:
        ct = (att.get("contentType") or "").lower()
        if ct.startswith("image/"):
            t = "image"
        elif ct.startswith("video/"):
            t = "video"
        elif ct.startswith("audio/"):
            t = "audio"
        else:
            t = "file"
        if t not in tags:
            tags.append(t)

    embeds = msg.get("embeds") or []
    if embeds:
        tags.append("embed")
        for emb in embeds:
            url = emb.get("url") or ""
            if url and "link" not in tags:
                tags.append("link")
            provider = emb.get("provider", {}) or {}
            provider_name = (provider.get("name") or "").lower()
            if provider_name in ("tenor", "giphy") and "gif" not in tags:
                tags.append("gif")

    if re.search(r"<[@#][@&!]?\d+>", content):
        tags.append("mention")

    if "```" in content:
        tags.append("code")

    if ">>> " in content or content.startswith("> "):
        tags.append("quote")

    return tags


# ── Database helpers ────────────────────────────────────────────────────────

def init_db() -> sqlite3.Connection:
    """Create the database and schema if they don't exist."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript(SCHEMA_SQL)

    # Migrations from old schema versions
    for old_col, new_col in [("total_chunks", "total_batches"),
                             ("completed_chunks", "completed_batches")]:
        try:
            conn.execute(f"ALTER TABLE scrape_state RENAME COLUMN {old_col} TO {new_col}")
        except sqlite3.OperationalError:
            pass

    # Add cursor column if missing (it was last_export_after INTEGER before)
    try:
        conn.execute("ALTER TABLE scrape_state ADD COLUMN last_export_cursor INTEGER")
    except sqlite3.OperationalError:
        pass

    # Stamp cursor from last_export_after or from newest_timestamp for existing data
    cur = conn.execute(
        "SELECT channel_id, last_export_after, newest_timestamp FROM scrape_state "
        "WHERE last_export_cursor IS NULL"
    )
    for row in cur.fetchall():
        cursor = row["last_export_after"] or row["newest_timestamp"] or 0
        conn.execute(
            "UPDATE scrape_state SET last_export_cursor = ? WHERE channel_id = ?",
            (cursor, row["channel_id"]),
        )

    # Add batch_num / window columns to scrape_log
    try:
        conn.execute(
            "ALTER TABLE scrape_log ADD COLUMN batch_num INTEGER NOT NULL DEFAULT 0"
        )
    except sqlite3.OperationalError:
        pass
    try:
        conn.execute(
            "ALTER TABLE scrape_log ADD COLUMN window_start INTEGER"
        )
    except sqlite3.OperationalError:
        pass
    try:
        conn.execute(
            "ALTER TABLE scrape_log ADD COLUMN window_end INTEGER"
        )
    except sqlite3.OperationalError:
        pass

    conn.commit()
    return conn


# ── DCE wrapper ─────────────────────────────────────────────────────────────

def get_dce_channels() -> list[dict[str, Any]]:
    """Discover all channels in the guild using DCE."""
    cmd = [
        DCE_BINARY,
        "channels",
        "--guild", GUILD_ID,
        "--include-vc", "false",
    ]

    log.info("Discovering server channels...")
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=300, env=dce_env())

    if result.returncode != 0:
        log.error(f"DCE channel discovery failed:\n{summarise_stderr(result.stderr)}")
        return []

    channels: list[dict[str, Any]] = []
    for line in result.stdout.strip().splitlines():
        line = line.strip()
        if not line or not line[0].isdigit():
            continue
        parts = re.split(r"\s+\|\s", line, maxsplit=1)
        if len(parts) != 2:
            continue
        ch_id = parts[0].strip()
        name_part = parts[1].strip()
        slash_idx = name_part.find(" / ")
        if slash_idx != -1:
            category = name_part[:slash_idx].strip()
            name = name_part[slash_idx + 3:].strip()
        else:
            category = ""
            name = name_part
        channels.append({
            "id": ch_id,
            "name": name,
            "category": category,
            "type": 0,
            "typeName": "text",
            "position": 0,
        })
    return channels


def run_dce_export(
    channel_id: str,
    after_ts: int,
    before_ts: int,
    output_dir: Path,
) -> list[Path]:
    """Export one channel, plus its threads, for a time window via DCE.

    `--include-threads All` makes DCE write one file per channel/thread, so the
    output must be a directory template (one `<channel id>.json` per channel),
    not a single file path. That mismatch was the cause of the Sept-Dec 2026 outage.

    Returns the JSON files written. Raises PermissionError if the channel itself
    is forbidden (403) and DCEExportError for any other failure.
    """
    after_str = fmt_ts(after_ts)
    before_str = fmt_ts(before_ts)
    output_dir.mkdir(parents=True, exist_ok=True)

    cmd = [
        DCE_BINARY,
        "export",
        "--channel", channel_id,
        "-f", "Json",
        "-o", f"{output_dir}/%c.json",
        "--after", after_str,
        "--before", before_str,
        "--include-threads", "All",
        "--respect-rate-limits",
    ]

    log.debug(f"Running DCE: {' '.join(cmd)}")
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=3600, env=dce_env())
    except subprocess.TimeoutExpired:
        raise DCEExportError(f"DCE timed out exporting channel {channel_id}")

    parent_file = output_dir / f"{channel_id}.json"
    files = sorted(output_dir.glob("*.json"))
    err = result.stderr or ""

    if result.returncode != 0:
        if "MESSAGE_CONTENT" in err:
            raise ContentIntentError(
                "Discord withheld message content: the token is a bot account without the "
                "MESSAGE_CONTENT privileged intent. Nothing from this window was stored.")
        forbidden = "forbidden" in err.lower()
        if forbidden and not parent_file.exists():
            log.warning(f"Channel {channel_id} is forbidden (403) — skipping")
            raise PermissionError(f"Channel {channel_id} is forbidden (403)")
        if forbidden:
            # The channel exported, but some (private) threads are off limits.
            log.warning(f"Channel {channel_id}: some threads are forbidden; keeping the rest:\n"
                        f"{summarise_stderr(err)}")
        else:
            raise DCEExportError(f"DCE export failed (exit {result.returncode}):\n{summarise_stderr(err)}")

    if not parent_file.exists():
        raise DCEExportError(f"DCE produced no output file for channel {channel_id}")

    return files


# ── JSON parsing ────────────────────────────────────────────────────────────

def parse_export_file(json_path: str, channel_id: str = "") -> tuple[list[dict], list[dict], list[dict], int, int]:
    """Parse a DCE export JSON file and extract messages and reactions.

    `channel_id` is the channel that was requested. A file for a different
    channel ID is one of its threads: its messages are stored under the parent
    `channel_id` with `thread_id` set to the thread's ID.

    Returns (messages, reactions, users, oldest_ts, newest_ts).
    """
    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    file_thread_id: Optional[str] = None
    if isinstance(data, dict):
        messages_raw = data.get("messages", [])
        ch_wrapper = data.get("channel") or {}
        file_channel_id = str(ch_wrapper.get("id", "")) if isinstance(ch_wrapper, dict) else ""
        if not channel_id:
            channel_id = file_channel_id
        elif file_channel_id and file_channel_id != channel_id:
            file_thread_id = file_channel_id
    else:
        messages_raw = data

    messages: list[dict] = []
    reactions: list[dict] = []
    user_cache: dict[str, dict] = {}
    oldest_ts = 2**62
    newest_ts = 0

    for msg in messages_raw:
        author_data = msg.get("author") or {}
        if SKIP_BOTS and author_data.get("isBot", False):
            continue

        author_id = author_data.get("id", "")
        if author_id and author_id not in user_cache:
            user_cache[author_id] = {
                "id": author_id,
                "name": author_data.get("name", ""),
                "global_name": author_data.get("globalName", ""),
                "display_name": author_data.get("nickname", author_data.get("displayName", "")),
                "discriminator": author_data.get("discriminator", ""),
                "is_bot": 1 if author_data.get("isBot", False) else 0,
                "avatar_url": author_data.get("avatarUrl", ""),
                "first_seen": now_ts(),
            }

        ts = parse_dce_timestamp(msg.get("timestamp", ""))
        ts_edited = parse_dce_timestamp(msg.get("timestampEdited") or "")
        if ts < oldest_ts:
            oldest_ts = ts
        if ts > newest_ts:
            newest_ts = ts

        content = msg.get("content", "") or ""
        tags: list[str] = []
        if CAPTURE_TAGS:
            tags = detect_tags(msg, content)

        reply_to = None
        ref = msg.get("referencedMessage")
        if ref:
            reply_to = ref.get("id") if isinstance(ref, dict) else str(ref)

        thread_id = file_thread_id
        thread = msg.get("thread")
        if thread_id is None and thread:
            thread_id = thread.get("id") if isinstance(thread, dict) else str(thread)

        messages.append({
            "id": msg["id"],
            "channel_id": channel_id,
            "author_id": author_id,
            "timestamp": ts,
            "timestamp_edited": ts_edited if ts_edited else None,
            "type": msg.get("type", "Default"),
            "content": content,
            "tags": json.dumps(tags, ensure_ascii=False) if tags else None,
            "reply_to_message_id": reply_to,
            "thread_id": thread_id,
            "is_pinned": 1 if msg.get("isPinned", False) else 0,
            "attachment_count": len(msg.get("attachments") or []),
            "sticker_count": len(msg.get("stickers") or []),
            "embed_count": len(msg.get("embeds") or []),
        })

        if CAPTURE_REACTIONS:
            for reaction in msg.get("reactions") or []:
                emoji = reaction.get("emoji") or {}
                emoji_name = emoji.get("name", "?")
                emoji_id = emoji.get("id")
                users = reaction.get("users") or []
                for u in users:
                    uid = u.get("id", "") if isinstance(u, dict) else ""
                    if uid:
                        reactions.append({
                            "message_id": msg["id"],
                            "emoji_name": emoji_name,
                            "emoji_id": emoji_id,
                            "user_id": uid,
                        })

    if not messages:
        oldest_ts = 0
        newest_ts = 0

    return messages, reactions, list(user_cache.values()), oldest_ts, newest_ts


# ── DB insert helpers ───────────────────────────────────────────────────────

def insert_users(conn: sqlite3.Connection, users: list[dict]):
    if not users:
        return
    conn.executemany(
        """INSERT OR IGNORE INTO users(id, name, global_name, display_name,
           discriminator, is_bot, avatar_url, first_seen)
           VALUES(:id, :name, :global_name, :display_name,
           :discriminator, :is_bot, :avatar_url, :first_seen)""",
        users,
    )


def batch_insert(conn: sqlite3.Connection, messages: list[dict], reactions: list[dict]):
    """Insert new rows only. INSERT OR IGNORE never touches a stored row, so a
    re-scrape (including one where Discord withheld content) can never replace
    stored text with blanks. Keep it that way: an upsert here would need
    COALESCE(NULLIF(excluded.content, ''), messages.content) for every column."""
    if not messages:
        return
    conn.executemany(
        """INSERT OR IGNORE INTO messages(
           id, channel_id, author_id, timestamp, timestamp_edited,
           type, content, tags, reply_to_message_id, thread_id,
           is_pinned, attachment_count, sticker_count, embed_count)
           VALUES(:id, :channel_id, :author_id, :timestamp, :timestamp_edited,
           :type, :content, :tags, :reply_to_message_id, :thread_id,
           :is_pinned, :attachment_count, :sticker_count, :embed_count)""",
        messages,
    )
    if reactions:
        conn.executemany(
            """INSERT OR IGNORE INTO reactions(message_id, emoji_name, emoji_id, user_id)
               VALUES(:message_id, :emoji_name, :emoji_id, :user_id)""",
            reactions,
        )


# ── Temp file cleanup ───────────────────────────────────────────────────────

def cleanup_temp_files():
    if not EXPORT_DIR.exists():
        return
    count = 0
    for f in EXPORT_DIR.iterdir():
        if f.is_dir() and f.name.startswith("export_"):
            shutil.rmtree(f, ignore_errors=True)
            count += 1
            continue
        if f.suffix == ".json" and not f.name.startswith("_"):
            try:
                f.unlink()
                count += 1
            except OSError:
                pass
    if count:
        log.info(f"Cleaned up {count} leftover export file(s) from previous run")


# ── Core scrape logic ───────────────────────────────────────────────────────

def scrape_batch(
    conn: sqlite3.Connection,
    channel_id: str,
    after_ts: int,
    before_ts: int,
    batch_num: int,
) -> tuple[int, int, int, int, int]:
    """Scrape one time-window batch (the channel and its threads).

    Returns (messages_added, reactions_added, oldest_ts, newest_ts, threads_with_messages).
    Raises PermissionError on 403 and DCEExportError on any other failure, so
    the caller never advances the cursor past a window that was not stored.
    """
    output_dir = EXPORT_DIR / f"export_{channel_id}_{batch_num}_{os.getpid()}"
    if output_dir.exists():
        shutil.rmtree(output_dir)

    log.debug(f"  Batch {batch_num}: {fmt_ts(after_ts)} → {fmt_ts(before_ts)}")

    try:
        files = run_dce_export(channel_id, after_ts, before_ts, output_dir)

        messages: list[dict] = []
        reactions: list[dict] = []
        users: dict[str, dict] = {}
        oldest_ts, newest_ts, threads = 0, 0, 0
        for path in files:
            try:
                f_msgs, f_reacts, f_users, f_old, f_new = parse_export_file(str(path), channel_id)
            except Exception as e:
                raise DCEExportError(f"Failed to parse export {path.name}: {e}") from e
            if not f_msgs:
                continue
            if path.stem != channel_id:
                threads += 1
            messages.extend(f_msgs)
            reactions.extend(f_reacts)
            for u in f_users:
                users.setdefault(u["id"], u)
            oldest_ts = f_old if not oldest_ts else min(oldest_ts, f_old)
            newest_ts = max(newest_ts, f_new)
    finally:
        shutil.rmtree(output_dir, ignore_errors=True)

    if not messages:
        return 0, 0, 0, 0, 0

    if looks_content_stripped(messages):
        raise ContentIntentError(
            f"All {len(messages)} messages in channel {channel_id} "
            f"({fmt_ts(after_ts)} → {fmt_ts(before_ts)}) came back with no content; "
            "refusing to store blank rows.")

    insert_users(conn, list(users.values()))
    for i in range(0, len(messages), BATCH_SIZE):
        msg_batch = messages[i:i + BATCH_SIZE]
        msg_ids = {m["id"] for m in msg_batch}
        react_batch = [r for r in reactions if r["message_id"] in msg_ids]
        batch_insert(conn, msg_batch, react_batch)

    log.info(f"  → {len(messages)} msgs ({threads} thread(s) with messages), {len(reactions)} reacts")
    return len(messages), len(reactions), oldest_ts, newest_ts, threads


def scrape_channel(
    conn: sqlite3.Connection,
    channel_id: str,
    channel_name: str,
    full_scrape: bool = False,
    user_after: Optional[int] = None,
    user_before: Optional[int] = None,
    force: bool = False,
) -> str:
    """Scrape a single channel in time-windowed batches.

    Each batch covers TIME_WINDOW seconds of history.
    Between batches: jittered CHUNK_DELAY pause.
    Resume via last_export_cursor (unix ts) stored in scrape_state.

    Returns "ok", "skipped", "blocked" or "failed". On failure the cursor stays
    at the start of the failed window and the status is 'failed', so the next
    run retries that window instead of skipping it.
    """
    if channel_id in BLOCKED_CHANNEL_IDS:
        log.info(f"  Skipping inaccessible channel '{channel_name}'")
        conn.execute(
            "INSERT INTO scrape_state(channel_id, status, updated_at) VALUES(?, 'blocked', ?) "
            "ON CONFLICT(channel_id) DO UPDATE SET status='blocked', updated_at=excluded.updated_at",
            (channel_id, now_ts()),
        )
        conn.commit()
        return "blocked"

    # Check state
    cur = conn.execute(
        "SELECT status, total_messages, total_batches FROM scrape_state WHERE channel_id = ?",
        (channel_id,),
    )
    row = cur.fetchone()
    status = row["status"] if row else None

    if status == "complete" and not full_scrape and not force and not user_after and not user_before:
        log.info(f"  Channel '{channel_name}' already complete. Use --force to re-scrape.")
        return "skipped"

    # A channel that already returned 403 is not retried every night (each retry
    # is a pointless Discord request). --force or --full retries it.
    if status == "blocked" and not full_scrape and not force:
        log.info(f"  Channel '{channel_name}' was forbidden (403) before — skipping. Use --force to retry.")
        return "blocked"

    now = now_ts()

    # Capture current stored cursor for cursor-regression protection
    cur_stored = conn.execute(
        "SELECT last_export_cursor FROM scrape_state WHERE channel_id = ?",
        (channel_id,),
    ).fetchone()
    initial_stored_cursor = int(cur_stored["last_export_cursor"]) if cur_stored and cur_stored["last_export_cursor"] else 0
    # Reject snowflake IDs (from old migration) — they look like huge numbers
    if initial_stored_cursor > 2000000000:
        initial_stored_cursor = 0

    # Determine the starting cursor and end bound
    if user_before is not None:
        end_ts = min(user_before, now)
    else:
        end_ts = now

    if user_after is not None:
        # Explicit backfill: use user_after directly, ignore stored cursor
        cursor = user_after
        log.info(f"  Backfill: starting from {fmt_ts(cursor)}")
    elif full_scrape or force:
        cursor = HISTORY_START_TS
    elif status == "scraping":
        cur = conn.execute(
            "SELECT last_export_cursor FROM scrape_state WHERE channel_id = ?",
            (channel_id,),
        )
        srow = cur.fetchone()
        cursor = int(srow["last_export_cursor"]) if srow and srow["last_export_cursor"] else HISTORY_START_TS
        log.info(f"  Resuming from cursor {fmt_ts(cursor)}")
    else:
        # Incremental: resume from newest timestamp or cursor
        cur = conn.execute(
            "SELECT COALESCE(newest_timestamp, 0) as nt, last_export_cursor FROM scrape_state WHERE channel_id = ?",
            (channel_id,),
        )
        srow = cur.fetchone()
        cursor = max(int(srow["last_export_cursor"]) if srow and srow["last_export_cursor"] else 0, srow["nt"] or 0) if srow else 0
        if cursor == 0:
            cursor = HISTORY_START_TS
        log.info(f"  Incremental — starting from {fmt_ts(cursor)}")

    if cursor >= end_ts:
        log.info(f"  Channel '{channel_name}' is up to date.")
        return "ok"

    total_messages = 0
    total_reactions = 0
    total_threads = 0
    batch_count = 0
    channel_oldest: Optional[int] = None
    channel_newest: Optional[int] = None

    # Cursor regression floor: only active during explicit backfills
    cursor_floor = initial_stored_cursor if user_after is not None else 0

    # Adaptive window state
    current_window = TIME_WINDOW
    consecutive_empty = 0
    EMPTY_BATCHES_TO_GROW = 10
    MAX_WINDOW = 2592000  # 30 days

    # Calculate total batches for this run (rough estimate; adaptive windows change actual count)
    time_to_cover = end_ts - cursor
    total_batches_estimate = max(1, int((time_to_cover + TIME_WINDOW - 1) // TIME_WINDOW))

    # Initialise/reset state, preserving existing message/reaction counts
    conn.execute(
        """INSERT OR REPLACE INTO scrape_state(channel_id, status,
           total_batches, completed_batches, last_export_cursor, total_messages, total_reactions, updated_at)
           VALUES(?, 'scraping', ?, 0, ?,
           COALESCE((SELECT total_messages FROM scrape_state WHERE channel_id = ?), 0),
           COALESCE((SELECT total_reactions FROM scrape_state WHERE channel_id = ?), 0),
           ?)""",
        (channel_id, total_batches_estimate, max(cursor, cursor_floor), channel_id, channel_id, now),
    )
    conn.commit()

    while cursor < end_ts:
        batch_count += 1
        batch_log_start = now_ts()

        batch_start = cursor
        batch_end = min(cursor + current_window, end_ts)

        try:
            msgs_added, reacts_added, b_oldest, b_newest, b_threads = scrape_batch(
                conn, channel_id, cursor, batch_end, batch_count,
            )
        except ContentIntentError:
            conn.rollback()
            raise  # fatal for the whole run; handled in cmd_scrape
        except PermissionError:
            log.warning(f"  Channel '{channel_name}' blocked (403) — skipping")
            BLOCKED_CHANNEL_IDS.add(channel_id)
            conn.execute(
                "UPDATE scrape_state SET status = 'blocked', updated_at = ? WHERE channel_id = ?",
                (now_ts(), channel_id),
            )
            conn.commit()
            return "blocked"
        except Exception as e:
            # Leave last_export_cursor at the start of this window so it is retried.
            log.error(f"  Batch {batch_count} ({fmt_ts(batch_start)} → {fmt_ts(batch_end)}) failed: {e}")
            conn.rollback()
            conn.execute(
                "INSERT INTO scrape_log(channel_id, batch_num, window_start, window_end, "
                "messages_added, reactions_added, error, started_at, completed_at) "
                "VALUES(?, ?, ?, ?, 0, 0, ?, ?, ?)",
                (channel_id, batch_count, batch_start, batch_end, str(e)[:2000], batch_log_start, now_ts()),
            )
            conn.execute(
                "UPDATE scrape_state SET status = 'failed', updated_at = ? WHERE channel_id = ?",
                (now_ts(), channel_id),
            )
            conn.commit()
            log.error(f"  Channel '{channel_name}' FAILED — cursor kept at {fmt_ts(batch_start)}; "
                      f"{total_messages} msgs stored before the failure")
            return "failed"

        total_messages += msgs_added
        total_reactions += reacts_added
        total_threads += b_threads

        if msgs_added > 0:
            if channel_oldest is None or b_oldest < channel_oldest:
                channel_oldest = b_oldest
            if channel_newest is None or b_newest > channel_newest:
                channel_newest = b_newest
            # Reset adaptive window — messages found
            if current_window != TIME_WINDOW:
                log.info(f"  Messages found — resetting window to {TIME_WINDOW//86400}d")
                current_window = TIME_WINDOW
            consecutive_empty = 0
        else:
            consecutive_empty += 1
            if consecutive_empty >= EMPTY_BATCHES_TO_GROW and current_window < MAX_WINDOW:
                old_window = current_window
                current_window = min(current_window * 2, MAX_WINDOW)
                consecutive_empty = 0
                log.info(f"  {EMPTY_BATCHES_TO_GROW} empty batches — window {old_window//86400}d → {current_window//86400}d")

        # Advance cursor and update state
        cursor = batch_end
        conn.execute(
            """UPDATE scrape_state SET
               completed_batches = completed_batches + 1,
               last_export_cursor = ?,
               total_messages = total_messages + ?,
               total_reactions = total_reactions + ?,
               updated_at = ?
               WHERE channel_id = ?""",
            (max(cursor, cursor_floor), msgs_added, reacts_added, now_ts(), channel_id),
        )
        conn.commit()

        conn.execute(
            "INSERT INTO scrape_log(channel_id, batch_num, window_start, window_end, "
            "messages_added, reactions_added, duration_secs, started_at, completed_at) "
            "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (channel_id, batch_count, batch_start, cursor,
             msgs_added, reacts_added, now_ts() - batch_log_start, batch_log_start, now_ts()),
        )
        conn.commit()

        if cursor >= end_ts:
            break

        # Heartbeat: log progress every 50 batches
        if batch_count % 50 == 0 and total_messages > 0:
            log.info(f"  Progress: {batch_count} batches, {total_messages} msgs, {total_reactions} reacts")

        # Shorter throttle for empty batches
        if msgs_added > 0:
            delay = jittered_delay(CHUNK_DELAY)
        else:
            delay = 0
        if delay > 0:
            time.sleep(delay)

    # Mark complete
    conn.execute(
        """UPDATE scrape_state SET status = 'complete',
           oldest_timestamp = COALESCE(?, oldest_timestamp),
           newest_timestamp = COALESCE(?, newest_timestamp),
           updated_at = ?
           WHERE channel_id = ?""",
        (channel_oldest, channel_newest, now_ts(), channel_id),
    )
    conn.commit()

    log.info(f"  Channel '{channel_name}' done: {total_messages} msgs "
             f"({total_threads} thread export(s) with messages), {total_reactions} reacts in {batch_count} batch(es)")
    return "ok"


# ── Top-level commands ──────────────────────────────────────────────────────

def cmd_discover(args: argparse.Namespace):
    """Discover and list all channels in the server."""
    conn = init_db()
    channels = get_dce_channels()

    if not channels:
        log.error("No channels discovered. Check your token and guild ID.")
        sys.exit(1)

    channels.sort(key=lambda c: (c.get("category") or "", c.get("position", 999), c.get("name", "")))

    print(f"\nDiscovered {len(channels)} channels in guild {GUILD_ID}:\n")
    print(f"{'ID':<22} {'TYPE':<15} {'NAME':<30} {'CATEGORY'}")
    print("-" * 90)

    for ch in channels:
        ch_type_num = ch.get("type", 0)
        if ch_type_num in SKIP_CHANNEL_TYPES:
            continue
        print(f"{ch['id']:<22} {ch.get('typeName', str(ch_type_num)):<15} {ch['name']:<30} {ch.get('category', '')}")
        conn.execute(
            "INSERT OR IGNORE INTO channels(id, name, category, type, position) VALUES(?, ?, ?, ?, ?)",
            (ch["id"], ch["name"], ch.get("category") or None, ch.get("typeName", str(ch_type_num)), ch.get("position")),
        )

    conn.commit()
    conn.close()
    print()


def cmd_scrape(args: argparse.Namespace):
    """Scrape messages from the server."""
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    cleanup_temp_files()

    conn = init_db()

    cur = conn.execute("SELECT COUNT(*) as cnt FROM channels")
    if cur.fetchone()["cnt"] == 0:
        log.info("No channels in DB — discovering channels first...")
        channels = get_dce_channels()
        if not channels:
            log.error("No channels discovered. Check your token.")
            sys.exit(1)
        for ch in channels:
            ch_type_num = ch.get("type", 0)
            if ch_type_num in SKIP_CHANNEL_TYPES or ch.get("id", "") in EXCLUDE_CHANNEL_IDS:
                continue
            conn.execute(
                "INSERT OR IGNORE INTO channels(id, name, category, type, position) VALUES(?, ?, ?, ?, ?)",
                (ch["id"], ch.get("name", ""), ch.get("category") or None,
                 ch.get("typeName", str(ch_type_num)), ch.get("position")),
            )
        conn.commit()

    user_after: Optional[int] = None
    user_before: Optional[int] = None
    if args.after:
        dt = datetime.strptime(args.after, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        user_after = int(dt.timestamp())
    if args.before:
        dt = datetime.strptime(args.before, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        user_before = int(dt.timestamp())

    if args.channel:
        if args.channel in EXCLUDE_CHANNEL_IDS:
            log.error(f"Channel {args.channel} is in EXCLUDE_CHANNEL_IDS and must not be scraped.")
            sys.exit(1)
        cur = conn.execute("SELECT id, name FROM channels WHERE id = ?", (args.channel,))
        rows = cur.fetchall()
        if not rows:
            log.error(f"Channel {args.channel} not found in database.")
            sys.exit(1)
    else:
        cur = conn.execute("SELECT id, name FROM channels ORDER BY position ASC, name ASC")
        rows = cur.fetchall()

    # Excluded channels (e.g. the private #vip-abuse) are never exported.
    excluded = [r for r in rows if r["id"] in EXCLUDE_CHANNEL_IDS]
    rows = [r for r in rows if r["id"] not in EXCLUDE_CHANNEL_IDS]
    if excluded:
        log.info(f"Excluding {len(excluded)} channel(s) listed in EXCLUDE_CHANNEL_IDS")

    if not rows:
        log.error("No channels to scrape.")
        sys.exit(1)

    log.info(f"Scraping {len(rows)} channel(s)...")

    # Reset completed channels to pending so status shows current-run progress
    # (blocked channels are synced separately below)
    conn.execute(
        "UPDATE scrape_state SET status = 'pending', updated_at = ? WHERE status = 'complete'",
        (now_ts(),),
    )
    # Ensure channels we already know are blocked are marked correctly
    for ch_id in BLOCKED_CHANNEL_IDS:
        conn.execute(
            "UPDATE scrape_state SET status = 'blocked', updated_at = ? WHERE channel_id = ? AND status != 'blocked'",
            (now_ts(), ch_id),
        )
    conn.commit()

    failed: list[str] = []
    consecutive_failures = 0
    aborted = False

    for idx, row in enumerate(rows, 1):
        cid = row["id"]
        cname = row["name"]
        log.info(f"[{idx}/{len(rows)}] Channel: #{cname} ({cid})")

        try:
            result = scrape_channel(
                conn=conn,
                channel_id=cid,
                channel_name=cname,
                full_scrape=args.full,
                user_after=user_after,
                user_before=user_before,
                force=args.force,
            )
        except ContentIntentError as e:
            log.error(f"ABORTING RUN: {e}")
            conn.execute(
                "UPDATE scrape_state SET status = 'failed', updated_at = ? WHERE channel_id = ?",
                (now_ts(), cid),
            )
            conn.commit()
            failed.append(f"#{cname} ({cid}) [no message content]")
            aborted = True
            break

        if result == "failed":
            failed.append(f"#{cname} ({cid})")
            consecutive_failures += 1
            if consecutive_failures >= MAX_CONSECUTIVE_CHANNEL_FAILURES:
                log.error(f"{consecutive_failures} channels failed in a row — aborting the run "
                          f"(token, DCE or Discord problem?)")
                aborted = True
                break
        elif result == "ok":
            consecutive_failures = 0

        if result != "blocked" and idx < len(rows):
            delay = jittered_delay(CHANNEL_DELAY)
            log.info(f"Channel #{cname} done — throttling {delay:.0f}s before next channel...")
            time.sleep(delay)

    conn.close()
    if failed:
        log.error(f"Scrape FAILED for {len(failed)} channel(s){' (run aborted)' if aborted else ''}: "
                  + ", ".join(failed))
        return failed
    log.info("Scrape complete.")
    return []


def cmd_status(args: argparse.Namespace):
    """Show scrape progress."""
    conn = init_db()

    cur = conn.execute("""
        SELECT
            c.name, c.id,
            COALESCE(s.status, 'not_started') as status,
            COALESCE(s.total_batches, 0) as total_batches,
            COALESCE(s.completed_batches, 0) as completed_batches,
            s.oldest_timestamp, s.newest_timestamp,
            (SELECT COUNT(*) FROM messages WHERE channel_id = c.id) as actual_messages,
            (SELECT COUNT(*) FROM reactions r JOIN messages m ON r.message_id = m.id WHERE m.channel_id = c.id) as actual_reactions
        FROM channels c
        LEFT JOIN scrape_state s ON s.channel_id = c.id
        ORDER BY
            CASE COALESCE(s.status, 'not_started')
                WHEN 'failed'      THEN 0
                WHEN 'scraping'    THEN 0
                WHEN 'pending'     THEN 1
                WHEN 'not_started' THEN 2
                WHEN 'complete'    THEN 3
                WHEN 'blocked'     THEN 4
            END,
            c.name ASC
    """)
    rows = cur.fetchall()

    if not rows:
        print("No channels in database.")
        conn.close()
        return

    active = [r for r in rows if r["status"] != "blocked"]
    blocked = [r for r in rows if r["status"] == "blocked"]

    print(f"\n  {'CHANNEL':<28} {'STATUS':<11} {'MSGS':>7} {'PROGRESS':<14} {'RANGE'}")
    print("  " + "-" * 90)

    total_msgs = 0
    total_reacts = 0
    total_batch_completed = 0
    status_counts = {"scraping": 0, "pending": 0, "complete": 0, "not_started": 0, "failed": 0}

    for r in active:
        name = r["name"]
        st = r["status"]
        msgs = r["actual_messages"]
        reacts = r["actual_reactions"]
        tb = r["total_batches"]
        cb = r["completed_batches"]
        ots = r["oldest_timestamp"]
        nts = r["newest_timestamp"]

        if st == "complete":
            prog = "done"
        elif st == "scraping" and tb > 0:
            pct = min(cb / tb * 100, 99.9)
            prog = f"{cb}/{tb} ({pct:.0f}%)"
        elif st == "pending":
            prog = "queued"
        else:
            prog = "-"

        range_str = f"{fmt_ts(ots) if ots else '-'} – {fmt_ts(nts) if nts else '-'}"[:22]
        print(f"  #{name:<26} {st:<11} {msgs:>7} {prog:<14} {range_str}")

        total_msgs += msgs
        total_reacts += reacts
        total_batch_completed += cb
        if st in status_counts:
            status_counts[st] += 1

    print("  " + "-" * 90)
    done = status_counts["complete"]
    scraping = status_counts["scraping"]
    queued = status_counts["pending"] + status_counts["not_started"]
    if status_counts["failed"]:
        print(f"  FAILED: {status_counts['failed']} channel(s) — see scrape_log.error")
    print(f"  {done} done, {scraping} active, {queued} queued  |  {total_msgs:,} msgs, {total_reacts:,} reacts, {total_batch_completed:,} batches")
    if blocked:
        bl_names = ", ".join(f"#{r['name']}" for r in blocked)
        print(f"  Blocked ({len(blocked)}): {bl_names}")
    print()

    conn.close()


def cmd_validate(args: argparse.Namespace):
    """Validate the setup."""
    dce_path = Path(DCE_BINARY)
    if not dce_path.exists():
        log.error(f"DCE binary not found at: {DCE_BINARY}")
        sys.exit(1)
    if not os.access(str(dce_path), os.X_OK):
        log.error(f"DCE binary at {DCE_BINARY} is not executable")
        sys.exit(1)
    log.info(f"DCE binary found: {DCE_BINARY}")

    if DISCORD_TOKEN == "YOUR_TOKEN_HERE":
        log.error("secrets.py still has placeholder token.")
        sys.exit(1)
    log.info("Token is set")

    try:
        result = subprocess.run([DCE_BINARY, "--version"], capture_output=True, text=True, timeout=30)
        if result.returncode == 0:
            log.info(f"DCE version: {result.stdout.strip() or result.stderr.strip()}")
    except FileNotFoundError:
        log.error(f"DCE binary not executable. Try: chmod +x {DCE_BINARY}")
        sys.exit(1)

    log.info("Testing channel discovery...")
    channels = get_dce_channels()
    if channels:
        text_channels = [c for c in channels if c.get("type", 0) not in SKIP_CHANNEL_TYPES]
        log.info(f"Discovered {len(text_channels)} text channels (out of {len(channels)} total)")
    else:
        log.error("Channel discovery failed — check token")
        sys.exit(1)

    log.info("All checks passed!")


# ── CLI ─────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="SponsorBlock Full Server Discord Scraper",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    p_discover = subparsers.add_parser("discover", help="List all server channels")
    p_scrape = subparsers.add_parser("scrape", help="Scrape messages from channels")
    p_scrape.add_argument("--channel", help="Scrape only this channel ID")
    p_scrape.add_argument("--after", help="Only messages after this date (YYYY-MM-DD)")
    p_scrape.add_argument("--before", help="Only messages before this date (YYYY-MM-DD)")
    p_scrape.add_argument("--full", action="store_true", help="Full historical scrape (ignore state)")
    p_scrape.add_argument("--force", action="store_true", help="Re-scrape completed channels")
    p_scrape.add_argument("--no-cleanup", action="store_true", help="Don't clean temp files on start")
    p_status = subparsers.add_parser("status", help="Show scrape progress")
    p_validate = subparsers.add_parser("validate", help="Check setup is correct")

    args = parser.parse_args()

    if args.command == "discover":
        cmd_discover(args)
    elif args.command == "scrape":
        lock_file = acquire_scrape_lock()
        try:
            failed = cmd_scrape(args)
        finally:
            lock_file.close()
        if failed:
            sys.exit(1)
    elif args.command == "status":
        cmd_status(args)
    elif args.command == "validate":
        cmd_validate(args)


if __name__ == "__main__":
    main()
