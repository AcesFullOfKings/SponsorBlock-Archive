# ============================================================
# Configuration for SponsorBlock Full Server Discord Scraper
# ============================================================

import os
from pathlib import Path

# --- Project paths ----------------------------------------------------------

PROJECT_DIR = Path(__file__).parent
DCE_PATH = PROJECT_DIR / "DiscordChatExporter" / "DiscordChatExporter.Cli"
DCE_BINARY = str(DCE_PATH)

EXPORT_DIR = PROJECT_DIR / "temp"
DB_PATH = str(PROJECT_DIR / "sponsorblock.db")
LOG_PATH = str(PROJECT_DIR / "scraper.log")

# --- Publishing -------------------------------------------------------------

# daily_publish.py copies the DB to the NAS through a host that has the NAS
# mounted. The host is private, so it is read from secrets.py:
#     PUBLISH_HOST = "user@host"
PUBLISH_DIR = "/mnt/WhiteBox/SponsorBlock/public files"

# --- Server settings --------------------------------------------------------

# SponsorBlock discord server guild ID
GUILD_ID = "603643120093233162"

# --- Scraping settings ------------------------------------------------------

# Time window for each DCE export in seconds.
# Each batch covers TIME_WINDOW seconds of channel history.
# DCE internally paginates through all messages in this window.
# Smaller = fewer API calls per DCE invocation = gentler on Discord.
# 86400 = 1 day (conservative). Bump to 604800 (7 days) once you trust it.
TIME_WINDOW = 86400

# How many parsed messages to buffer before committing to DB
BATCH_SIZE = 500

# --- Throttling --------------------------------------------------------------

# Minimum delay (seconds) between chunk exports for the same channel.
# Actual delay is CHUNK_DELAY plus jitter: random between 50% and 150% of this value.
# Start conservative: the account has had a Discord warning before.
CHUNK_DELAY = 20

# Minimum delay (seconds) between finishing one channel and starting the next.
# Same jitter as above. Helps the traffic pattern look less bot-like.
CHANNEL_DELAY = 10

# Jitter range as a fraction of the base delay.
# random.uniform(base_delay * (1 - JITTER_FRAC), base_delay * (1 + JITTER_FRAC))
JITTER_FRAC = 0.5

# --- Feature flags ----------------------------------------------------------

# Whether to skip bot-authored messages
SKIP_BOTS = True

# Whether to capture reactions
CAPTURE_REACTIONS = True

# Whether to capture message tags (image, video, reply, etc.)
CAPTURE_TAGS = True

# --- Channel settings -------------------------------------------------------

# Channel types to skip (based on Discord's API type numbers)
# 2 = voice; 4 = category; 5 = announcement; 6 = store; 13 = stage
SKIP_CHANNEL_TYPES = {2, 4, 6, 13}

# Optionally, manually exclude specific channel IDs here
# 659062217421094922 = #first-time-submissions (403 forbidden)
# 737501773358694431 = #vip-abuse-😎 (private channel, must never be scraped)
EXCLUDE_CHANNEL_IDS = {"659062217421094922", "737501773358694431"}
