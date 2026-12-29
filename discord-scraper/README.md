# SponsorBlock Discord scraper

This folder holds a scraper that archives the SponsorBlock Discord server into a SQLite database (`sponsorblock.db`). It covers channels, threads, messages, reactions and users. Each night it publishes a copy of the database to the WhiteBox NAS as `SponsorBlock_discord_<date>.db`, in the `public files` folder.

It uses [DiscordChatExporter](https://github.com/Tyrrrz/DiscordChatExporter) (DCE) CLI v2.47.2 to export messages in time windows. Each export covers one channel and its threads. The exported JSON is parsed into the database.

## Current status (2026-12-29)

**Not collecting.** There are two problems:

1. **2026-09-07 to now: thread export misconfiguration.** The code in this folder fixes it. Before the fix, every channel that has threads failed with "output path is neither a directory nor a template". The old code then advanced its cursor anyway and published a stale DB. Nothing from 2026-09-07 onward was stored for the busy channels.
2. **2026-10-10 to now: Discord withholds message content.** DCE reports `Provided bot account is missing the MESSAGE_CONTENT privileged intent`. The token belongs to a bot. Until the bot has the **Message Content** privileged intent, Discord returns messages with no text. Turn it on in the Developer Portal: Bot → Message Content Intent. A bot in fewer than 100 servers can switch it on without review. The scraper now aborts in this case, so it never stores blank rows.

The fixed code has **not been deployed** yet. The machine still runs the previous version.

## Where it runs

- **Machine:** the always-on MacBook Air, in `~/Stuff/code/sponsorblock-full-scraper/`. That folder also holds the DCE build in `DiscordChatExporter/`, `secrets.py`, the database and the logs, none of which are in git.
- **Schedule:** launchd job `com.hex.sponsorblock-daily` (`com.hex.sponsorblock-daily.plist`, in `~/Library/LaunchAgents/`). It runs daily at 03:00 local time. It runs `daily_scrape.py`, which:
  1. runs `scraper.py scrape` (an incremental run from each channel's stored cursor);
  2. stops without publishing if the scrape failed, or if the newest stored message is more than 2 days old;
  3. runs `daily_publish.py`.
- **Publishing:** `daily_publish.py`:
  1. takes a consistent SQLite snapshot;
  2. copies it with scp to `<name>.db.partial` on the Pi (`PUBLISH_HOST`), which has the NAS mounted;
  3. checks the size and SHA-256 there;
  4. renames the copy into place;
  5. only then deletes older `SponsorBlock_discord_*.db` files. Nothing else in the folder is touched.
- **Python:** the `python.org` 3.10 framework build. It needs `python-dateutil`.

## Files

| File | Purpose |
|---|---|
| `scraper.py` | The scraper. Commands: `discover`, `scrape`, `status`, `validate` |
| `config.py` | Paths, guild ID, throttling, excluded channels, publish folder |
| `daily_scrape.py` | Nightly entry point (scrape → checks → publish). `--check-only` runs just the freshness check |
| `daily_publish.py` | Publishes to the NAS. `--dry-run` takes the snapshot and hash without contacting the Pi |
| `com.hex.sponsorblock-daily.plist` | launchd job. Replace `YOUR_USER` before installing |
| `secrets.example.py` | Copy to `secrets.py` and set `DISCORD_TOKEN` and `PUBLISH_HOST` |

## Behaviour worth knowing

- **Throttling:** channels are scraped one after another. Batches are one day each, with a jittered 20 s delay between batches that contain messages and 10 s between channels. A window that keeps coming back empty doubles in size, up to 30 days.
- **Threads:** a thread's messages are stored with `channel_id` set to the parent channel and `thread_id` set to the thread.
- **Failures:** a failed export leaves the channel's cursor at the start of the failed window and sets the channel's status to `failed`. The run continues and exits 1, listing the failed channels. After 3 failed channels in a row it aborts.
- **Missing content:** if DCE reports `MESSAGE_CONTENT`, or every normal message in a batch is blank, the whole run aborts and nothing is stored.
- **Inserts:** inserts are `INSERT OR IGNORE`. A re-scrape never overwrites stored rows, so stored text can never be replaced by blanks.
- **Excluded and blocked channels:** channels in `EXCLUDE_CHANNEL_IDS` (including the private `#vip-abuse`) are never exported. Channels that returned 403 before are skipped unless you pass `--force`.
- **Token handling:** the token reaches DCE through the `DISCORD_TOKEN` environment variable. It is never passed on the command line or written to the logs.

## Deploying

The live folder is not a git checkout. Copy the files across:

```bash
# on the Mac with this repo
scp discord-scraper/{scraper.py,config.py,daily_scrape.py,daily_publish.py} air:Stuff/code/sponsorblock-full-scraper/
# on the Air, once: add PUBLISH_HOST = "user@host" to secrets.py
```

Before deploying, back up on the Air. Use `sqlite3 sponsorblock.db ".backup backup-<date>/sponsorblock.db"`, not `cp`, and never back up while a scrape is running. Copy the scripts into the same folder.

You don't need to reload launchd unless the plist changes. Check the setup with `python3 scraper.py validate`.

## Backfilling the gap

Run this only once the bot has the Message Content intent. First test one short window:

```bash
python3 scraper.py scrape --channel 603643180663177220 --after 2026-09-06 --before 2026-09-08
```

Then backfill all channels:

```bash
python3 scraper.py scrape --after 2026-09-06
```

This takes many hours because of the throttling. Don't run it near 03:00: the lock refuses a second concurrent scrape. A backfill never moves a channel's stored cursor backwards.

## Known bugs not fixed yet

1. **Reactions and edits are captured once.** A message is stored the night after it is posted and never refreshed, so later reactions and edits are missed. Fixing this needs an upsert guarded by `COALESCE(NULLIF(excluded.content,''), content)`, plus reaction diffing.
2. **Custom emoji collide.** The reactions primary key is `(message_id, emoji_name, user_id)`, so two custom emoji with the same name collide.
3. **Profile changes are lost.** `users` uses `INSERT OR IGNORE`, so name and display-name changes are never recorded.
4. **New channels are never discovered.** Discovery only runs when the `channels` table is empty.
5. **A fresh database crashes `init_db()`.** It reads the legacy column `last_export_after`, which `SCHEMA_SQL` doesn't create.
6. **`--after`/`--before` are truncated to the minute.** This is harmless, because windows overlap and duplicates are ignored.
7. **The NAS gets the full 257 MB every night,** even when nothing changed. The publish step could skip the copy when the hash hasn't changed.
8. **The plist hard-codes paths.** It hard-codes the Python 3.10 framework path and absolute user paths.
