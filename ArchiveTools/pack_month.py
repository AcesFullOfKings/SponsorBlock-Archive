#!/usr/bin/env python3
"""
Pack a month of sponsorTimes CSVs into one interleaved .7z: sponsorTimes_2026-11-IL.7z

Each CSV is cut into 16 MB pieces, and the same piece of every day is stored side by
side. The previous day's copy of a row is then always inside the compression dictionary.

	python3 pack_month.py 2024-11 --source csvs --out new --old-archive sponsorTimes_2024-11.7z
	python3 pack_month.py 2026-12 --source csvs --out new --no-old-archive

With --old-archive, the days, sizes and CRC32s in the old archive are what the new one must
match. It refuses to start if any day is absent from --source, unless that day is named with
--damaged-day. A day that is only a loose CSV has to be named with --extra-day. A damaged day
that was partly filled in from other days is named with --rebuilt-day. Its file has to be called
YYYY-MM-DD_sponsorTimes_REBUILT.csv, and keeps that name in the archive.

The archive is called .part until it has been read back and every day has matched. The source
CSVs and the old archive are only ever read. Nothing here deletes them.
"""

import argparse
import calendar
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import zlib
from datetime import datetime, timedelta
from pathlib import Path

MB = 1 << 20
PIECE = 16 * MB
BATCH_GROUPS = 16  # groups of pieces held on disk at once: 16 x 31 days x 16 MB = about 8 GB
CSV_NAME = re.compile(r"(\d{4}-\d{2}-\d{2})_sponsorTimes\.csv")
REBUILT_NAME = re.compile(r"(\d{4}-\d{2}-\d{2})_sponsorTimes_REBUILT\.csv")
LOG = None
SEVEN_ZIP = shutil.which("7zz") or shutil.which("7z")


def log(text):
	line = f"{datetime.now():%Y-%m-%d %H:%M:%S} - {text}"
	print(line, flush=True)
	if LOG:
		with open(LOG, "a") as f:
			f.write(line + "\n")


def stop(text):
	log("STOPPED: " + text)
	sys.exit(1)


def members(archive):
	"""[(name, size, crc32)] for every file in an archive, in stored order."""
	result = subprocess.run([SEVEN_ZIP, "l", "-slt", "-t7z", str(archive)], capture_output=True, text=True)
	if result.returncode != 0:
		stop(f"7-Zip couldn't read {archive}")
	found = []
	for block in result.stdout.split("----------", 1)[-1].split("\n\n"):
		fields = dict(line.split(" = ", 1) for line in block.splitlines() if " = " in line)
		if "Path" in fields and not fields.get("Attributes", "").startswith("D"):
			found.append((fields["Path"], int(fields.get("Size") or 0), fields.get("CRC", "").upper()))
	return found


def check_days(month, source, old, extra, damaged, rebuilt):
	"""Work out which CSVs to pack, and refuse if any day is unaccounted for."""
	files = {}
	for path in sorted(source.glob(f"{month}-*_sponsorTimes.csv")):
		if CSV_NAME.fullmatch(path.name):
			files[path.name[:10]] = path
	overlap = (extra & damaged) | (extra & rebuilt) | (damaged & rebuilt)
	if overlap:
		stop(f"named as more than one of extra, damaged and rebuilt: {sorted(overlap)}")
	found = {path.name[:10]: path for path in source.glob(f"{month}-*.csv") if REBUILT_NAME.fullmatch(path.name)}
	if set(found) != rebuilt:
		stop(f"the REBUILT files in {source} don't fit --rebuilt-day: {sorted(set(found) ^ rebuilt)}")
	if rebuilt & set(files):
		stop(f"there is both an original and a rebuilt CSV for {sorted(rebuilt & set(files))}")
	files.update(found)
	if old is not None:
		for name, _, crc in old:
			if not CSV_NAME.fullmatch(name) or not name.startswith(month) or not crc:
				stop(f"the old archive holds something unexpected: {name}")
		old_days = {name[:10]: (size, crc) for name, size, crc in old}
		if len(old_days) != len(old):
			stop("the old archive holds the same day twice")
		if (damaged | rebuilt) - set(old_days):
			stop(f"--damaged-day or --rebuilt-day isn't in the old archive: {sorted((damaged | rebuilt) - set(old_days))}")
		absent = set(old_days) - set(files) - damaged
		if absent:
			stop(f"in the old archive but not in {source}: {sorted(absent)}")
		unexpected = set(files) - set(old_days) - extra
		if unexpected:
			stop(f"not in the old archive, and not named with --extra-day: {sorted(unexpected)}")
		if extra & set(old_days):
			stop(f"--extra-day is already in the old archive: {sorted(extra & set(old_days))}")
	else:
		old_days = {}
	if extra - set(files):
		stop(f"--extra-day has no CSV in {source}: {sorted(extra - set(files))}")
	for day in damaged:
		files.pop(day, None)
	if not files:
		stop(f"no CSVs for {month} in {source}")
	for day, path in files.items():
		if day in old_days and day not in rebuilt and path.stat().st_size != old_days[day][0]:
			stop(f"{path.name} is {path.stat().st_size} bytes, but {old_days[day][0]} in the old archive")
	return files, old_days


def read_piece(path, offset, length):
	with open(path, "rb", buffering=0) as f:
		f.seek(offset)
		data = b""
		while len(data) < length and (more := f.read(length - len(data))):
			data += more
	if len(data) != length:
		stop(f"short read from {path}: {len(data)} of {length} bytes at {offset}")
	return data


def next_time(clock, now):
	hour, minute = map(int, clock.split(":"))
	at = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
	return at if at > now else at + timedelta(days=1)


def wait_if_due(times, batch_seconds):
	"""Compressing needs over 3 GB of memory, even while it is paused. So don't start a batch that
	wouldn't be finished, with 10 minutes in hand, before one of these times. Wait until just after it."""
	now = datetime.now()
	due = [at for at in (next_time(clock, now) for clock in times) if (at - now).total_seconds() < batch_seconds * 1.25 + 600]
	if due:
		until = max(due) + timedelta(minutes=1)
		log(f"Waiting until {until:%H:%M}, so that no memory is held when another job starts")
		while (left := (until - datetime.now()).total_seconds()) > 0:
			time.sleep(min(left, 60))


def add(archive, cwd, *args):
	subprocess.run([SEVEN_ZIP, "a", "-t7z", "-bd", "-bso0", "-bsp0", "-mx3", "-md512m", "-mqs=off", *args[:-1], str(archive), args[-1]], cwd=cwd, check=True)


def read_back(archive):
	"""Stream every piece out of the archive: {csv name: (sha256, crc32, size)} and piece counts."""
	pieces = [(name, size) for name, size, _ in members(archive) if name.endswith(".csv")]
	sha, crc, total, last = {}, {}, {}, {}
	stream = subprocess.Popen([SEVEN_ZIP, "e", "-so", "-bd", "-t7z", str(archive), "*.csv"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
	for name, left in pieces:
		number, csv = name.split("_", 1)
		if int(number) != last.get(csv, 0) + 1:
			stop(f"piece out of order: {name}")
		last[csv] = int(number)
		while left:
			data = stream.stdout.read(min(left, 4 * MB))
			if not data:
				stop("the archive ended early")
			sha.setdefault(csv, hashlib.sha256()).update(data)
			crc[csv] = zlib.crc32(data, crc.get(csv, 0))
			total[csv] = total.get(csv, 0) + len(data)
			left -= len(data)
	extra = stream.stdout.read(1)
	stream.stdout.close()  # so that 7-Zip stops, rather than waiting for ever, if there is more
	if stream.wait() != 0 or extra:
		stop("7-Zip reported a problem reading the archive back")
	return sha, crc, total, last


def readme(month, name, csvs, missing, damaged, rebuilt, notes_on_days):
	notes = ""
	if missing:
		notes += "\nThese days were never captured, so they aren't here:\n  " + "\n  ".join(missing) + "\n"
	if damaged:
		notes += "\nThe only copies of these days are damaged, so they aren't here:\n  " + "\n  ".join(damaged) + "\n"
	if rebuilt:
		notes += "\nThese days were damaged and have been partly filled in from the days either side. They are\nNOT the original files, so don't treat them as separate data points:\n  " + "\n  ".join(rebuilt) + "\n"
	if notes_on_days:
		notes += "\nNotes:\n" + "".join(f"  {note}\n" for note in notes_on_days)
	return f"""SponsorBlock sponsorTimes CSVs for {month}

These are the original files, cut into numbered pieces so that they compress better.
The easiest way to unpack them is with extract_interleaved.py, from the page where you
downloaded this archive.

To get one day back by hand, extract its pieces in order into one file:

  7z e -so {name} "*_{csvs[0]}" > {csvs[0]}

(The command may be called 7zz or 7za. On Windows, run it in Command Prompt, not PowerShell.)

checksums.sha256 has the SHA-256 of each original CSV.
{notes}"""


def sha256_file(path):
	h = hashlib.sha256()
	with open(path, "rb") as f:
		while data := f.read(4 * MB):
			h.update(data)
	return h.hexdigest()


def main():
	global LOG
	parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
	parser.add_argument("month", help="for example 2026-11")
	parser.add_argument("--source", type=Path, required=True, help="folder with the CSVs (read only)")
	parser.add_argument("--out", type=Path, required=True)
	old_or_new = parser.add_mutually_exclusive_group(required=True)
	old_or_new.add_argument("--old-archive", type=Path, help="the original .7z that the result must match")
	old_or_new.add_argument("--no-old-archive", action="store_true", help="a new month that was never archived before")
	parser.add_argument("--extra-day", action="append", default=[], metavar="YYYY-MM-DD", help="a day that only exists as a loose CSV")
	parser.add_argument("--damaged-day", action="append", default=[], metavar="YYYY-MM-DD", help="a day to leave out because its only copy is damaged")
	parser.add_argument("--rebuilt-day", action="append", default=[], metavar="YYYY-MM-DD", help="a damaged day that was partly filled in from other days")
	parser.add_argument("--note", action="append", default=[], help="a line for the README, such as a day that was cut short when it was downloaded")
	parser.add_argument("--resume", action="store_true", help="carry on an interrupted run")
	parser.add_argument("--free-before", action="append", default=[], metavar="HH:MM", help="have no compression running at this time of day, because another job needs the memory")
	parser.add_argument("--min-free-gb", type=float, default=40)
	args = parser.parse_args()

	if not SEVEN_ZIP:
		sys.exit("7-Zip isn't installed")
	if not all(re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", clock) for clock in args.free_before):
		sys.exit("--free-before should look like 04:30")
	if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", args.month):
		sys.exit("The month should look like 2026-11")
	name = f"sponsorTimes_{args.month}-IL.7z"
	args.out.mkdir(parents=True, exist_ok=True)
	out = args.out.resolve()
	LOG = out / "log.txt"
	final, archive, work = out / name, out / (name + ".part"), out / f"{args.month}_pieces"
	if final.exists():
		stop(f"{final} already exists")
	if args.resume != archive.exists():
		stop(f"nothing to resume at {archive}" if args.resume else f"{archive} already exists: use --resume, or move it away")
	if not args.resume and work.exists():
		stop(f"{work} already exists. Move it away first.")

	old = members(args.old_archive) if args.old_archive else None
	files, old_days = check_days(args.month, args.source, old, set(args.extra_day), set(args.damaged_day), set(args.rebuilt_day))
	days = sorted(files)
	csvs = [files[d].name for d in days]
	sizes = [files[d].stat().st_size for d in days]
	year, month_number = map(int, args.month.split("-"))
	every_day = [f"{args.month}-{d:02}" for d in range(1, calendar.monthrange(year, month_number)[1] + 1)]
	missing = [d for d in every_day if d not in days and d not in args.damaged_day]
	if shutil.disk_usage(out).free < args.min_free_gb * 1e9:
		stop(f"less than {args.min_free_gb:g} GB free")
	log(f"Packing {len(days)} CSVs, {sum(sizes) / 1e9:.1f} GB, for {args.month}. Missing days: {', '.join(missing) or 'none'}. Damaged days left out: {', '.join(sorted(args.damaged_day)) or 'none'}")

	started = time.time()
	hashers = [hashlib.sha256() for _ in days]
	full_groups = min(sizes) // PIECE               # every day has a full piece
	all_groups = (max(sizes) + PIECE - 1) // PIECE  # the last few only have the longer days
	group, packed = 0, False
	work.mkdir(exist_ok=args.resume)
	if args.resume:
		for leftover in work.glob("*"):
			leftover.unlink()
		if any(member == "checksums.sha256" for member, _, _ in members(archive)):
			packed = True
			log("Already packed, so going straight to the checks")
		else:
			log("Reading back what is already packed")
			sha, _, _, counts = read_back(archive)
			group = max(counts.values(), default=0)
			if set(counts) != set(csvs) or set(counts.values()) != {group} or group > full_groups:
				stop("the part-finished archive can't be resumed. Move it away and start this month again.")
			hashers = [sha[csv] for csv in csvs]
			log(f"Carrying on after piece {group}/{all_groups}")

	batch_seconds = 1800
	while not packed and group < all_groups:
		wait_if_due(args.free_before, batch_seconds)
		batch_started = time.time()
		end = min(group + BATCH_GROUPS, full_groups if group < full_groups else all_groups)
		batch = []
		for i, day in enumerate(days):
			for g in range(group, end):
				length = min(PIECE, sizes[i] - g * PIECE)
				if length <= 0:
					break
				data = read_piece(files[day], g * PIECE, length)
				hashers[i].update(data)
				piece = work / f"{g + 1:04}_{csvs[i]}"
				piece.write_bytes(data)
				batch.append(piece)
		# one solid block per group, so each block starts with a fresh day and holds all its near-copies
		add(archive, work, f"-ms={len(days)}f" if end <= full_groups else "-ms=on", "*_sponsorTimes*.csv")
		for piece in batch:
			piece.unlink()
		group = end
		batch_seconds = time.time() - batch_started
		log(f"{group}/{all_groups} pieces of each day packed, archive is {archive.stat().st_size / 1e9:.2f} GB, {(time.time() - started) / 60:.0f} min")

	if not packed:
		(work / "checksums.sha256").write_text("".join(f"{h.hexdigest()}  {csv}\n" for csv, h in zip(csvs, hashers)))
		(work / "README.txt").write_text(readme(args.month, name, csvs, missing, sorted(args.damaged_day), sorted(args.rebuilt_day), args.note))
		add(archive, work, "*.txt")
		add(archive, work, "checksums.sha256")
		(work / "checksums.sha256").unlink()
		(work / "README.txt").unlink()
	work.rmdir()

	log("Reading the archive back to check every day")
	sha, crc, total, _ = read_back(archive)
	stored = subprocess.run([SEVEN_ZIP, "e", "-so", "-t7z", str(archive), "checksums.sha256"], capture_output=True, text=True, check=True).stdout
	stored = dict(reversed(line.split("  ", 1)) for line in stored.splitlines())
	bad = []
	if set(sha) != set(csvs) or set(stored) != set(csvs):
		bad.append("the set of days is wrong")
	report = {}
	for day, csv, size in zip(days, csvs, sizes):
		digest = sha[csv].hexdigest() if csv in sha else None
		ok = digest is not None and total[csv] == size and stored.get(csv) == digest
		if day in old_days and day not in args.rebuilt_day:
			# independent of anything this run read: the CRC32 that was stored when the old archive was made
			against = "old archive CRC32"
			ok = ok and f"{crc[csv]:08X}" == old_days[day][1]
		else:
			against = "second read of the source CSV"
			ok = ok and sha256_file(files[day]) == digest
		report[day] = {"ok": ok, "size": size, "sha256": digest, "crc32": f"{crc.get(csv, 0):08X}", "checked_against": against}
		if not ok:
			bad.append(day)
	if bad:
		stop("THESE DID NOT MATCH, so the archive is still called .part: " + ", ".join(bad))
	with open(archive, "rb+") as f:
		os.fsync(f.fileno())
	archive_sha = sha256_file(archive)
	archive.rename(final)
	(out / f"{name}.report.json").write_text(json.dumps({"archive": name, "size": final.stat().st_size, "sha256": archive_sha, "missing_days": missing, "damaged_days": sorted(args.damaged_day), "rebuilt_days": sorted(args.rebuilt_day), "notes": args.note, "days": report}, indent="\t"))
	log(f"{sum(sizes) / 1e9:.1f} GB became {final.stat().st_size / 1e9:.2f} GB in {(time.time() - started) / 60:.0f} min. All {len(days)} days match.")


if __name__ == "__main__":
	main()
