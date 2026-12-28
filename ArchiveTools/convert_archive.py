#!/usr/bin/env python3
"""
Convert the monthly sponsorTimes archives to interleaved ones, newest month first.

	python3 convert_archive.py --archives NAS/sponsorTimes_archive --loose NAS/sponsorTimes_archived \\
		--dest NAS/sponsorTimes_interleaved --work SSD/convert --config days.json [--repairs SSD/repairs] [--only 2021-09]

For each month: unpack the old archive to --work, pack and check it with pack_month.py, copy the
result to --dest, read that copy back, and only then clear the unpacked CSVs from --work.

--archives, --loose and --repairs are only ever read. The only things deleted are the CSVs this
script put in --work/<month>/csvs. The new archive also stays on --work, in the "done" folder.

A month that needs a decision (an unknown damaged day, or a CSV that isn't in the old archive) is
held and the next one is started. Anything else that goes wrong stops the run. Run the same command
again to carry on. To stop it between months, create a file called STOP in --work.

Exit codes: 0 all converted, 1 something went wrong and needs looking at, 2 some months are held
or still to do.

The config file, where every key is optional:
	{"damaged_days": ["2024-12-01"],   unreadable in the old archive, so take them from --repairs or --loose
	 "leave_out": ["2024-12-01"],      damaged days that may be left out if there is no good copy
	 "rebuilt": {"2024-07-12": "1.2%"}, damaged days that were partly filled in, and how much. If there is no
	                                   good copy, --repairs has to hold YYYY-MM-DD_sponsorTimes_REBUILT.csv
	 "extra_days": ["2025-11-30"],     days that only exist as a loose CSV
	 "notes": {"2025-05-04": "..."}}   lines for the README
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import zlib
from pathlib import Path

import pack_month as pack
from pack_month import CSV_NAME, MB, REBUILT_NAME, log, members, sha256_file, stop

RESTORED = "{} was damaged in the original archive. It was restored from another copy, which matches the size and CRC32 the archive had recorded."
REBUILT = "{}: about {} of this file was unreadable in the original archive, and was filled in from the days either side. In that part the view counts are approximate, and the order of the rows may differ."


class Held(Exception):
	"""This month needs a person to decide something. The others can go on."""


def drop_cache(path, whole_system):
	"""So that the next read comes from the disk, not from memory."""
	if whole_system:
		if subprocess.run(["sudo", "-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"]).returncode != 0:
			stop("couldn't clear the disk cache, so the check of the copy wouldn't mean anything")
	with open(path, "rb") as f:
		os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def copy(source, target):
	"""Copy to a new file, flush it to disk, and return the (size, crc32) of what was read."""
	size = crc = 0
	with open(source, "rb") as src, open(target, "wb") as dst:
		while data := src.read(4 * MB):
			dst.write(data)
			size += len(data)
			crc = zlib.crc32(data, crc)
		dst.flush()
		os.fsync(dst.fileno())
	return size, f"{crc:08X}"


def clear_csvs(folder, work):
	"""Delete the temporary CSVs. This is the only place anything is deleted."""
	if folder.is_symlink() or folder.name != "csvs" or folder.resolve().parent.parent != work.resolve():
		stop(f"refusing to clear {folder}")
	for path in folder.iterdir():
		if path.is_symlink() or not path.is_file() or not (CSV_NAME.fullmatch(path.name) or REBUILT_NAME.fullmatch(path.name)):
			stop(f"refusing to clear {folder}, because it holds something unexpected: {path.name}")
	for path in folder.iterdir():
		path.unlink()
	folder.rmdir()


def extract(archive, days, folder):
	"""Unpack some days. Returns those that 7-Zip said were damaged."""
	names = [f"{day}_sponsorTimes.csv" for day in days]
	result = subprocess.run([pack.SEVEN_ZIP, "e", "-t7z", "-y", "-bd", "-bso0", "-bsp0", f"-o{folder}", str(archive), *names], capture_output=True, text=True)
	if result.returncode == 0:
		return []
	damaged = set()
	for line in (result.stdout + result.stderr).splitlines():
		found = re.fullmatch(r"ERROR: (?:Data Error|CRC Failed) : (\S+)", line.strip())
		if found and found[1] in names:
			damaged.add(found[1][:10])
		elif line.strip().startswith("ERROR"):
			stop(f"7-Zip failed on {archive.name}: {line.strip()}")
	if not damaged:
		stop(f"7-Zip failed on {archive.name} with code {result.returncode}: {result.stderr.strip()[-500:]}")
	return sorted(damaged)


def unpack(month, archive, args, config, folder):
	"""Fill `folder` with every CSV of the month. Returns the arguments pack_month.py needs."""
	old = members(archive)
	stored = {name[:10]: (size, crc) for name, size, crc in old if CSV_NAME.fullmatch(name)}
	if len(stored) != len(old):
		raise Held("the old archive holds something other than one CSV per day")
	loose = {p.name[:10]: p for p in args.loose.glob(f"{month}-*_sponsorTimes.csv") if CSV_NAME.fullmatch(p.name)}
	extra = sorted(d for d in config["extra_days"] if d.startswith(month))
	unknown = set(loose) - set(stored) - set(extra)
	if unknown:
		raise Held(f"loose CSVs that aren't in the old archive or in extra_days: {sorted(unknown)}")
	if set(extra) - set(loose) or set(extra) & set(stored):
		raise Held(f"extra_days doesn't fit what is there: {extra}")

	needed = sum(size for size, _ in stored.values()) + sum(loose[d].stat().st_size for d in extra)
	if shutil.disk_usage(args.work).free < needed + args.spare_gb * 1e9:
		stop(f"not enough space to unpack {month}: it needs {needed / 1e9:.0f} GB plus {args.spare_gb:g} GB to spare")
	folder.mkdir(parents=True)
	known = {d for d in config["damaged_days"] if d in stored}
	log(f"{month}: unpacking {len(stored) - len(known)} days, {needed / 1e9:.1f} GB")
	good = sorted(set(stored) - known)
	damaged = extract(archive, good, folder) if good else []
	if damaged:
		log(f"{month}: reading these again, in case it was a passing fault: {', '.join(damaged)}")
		drop_cache(archive, args.drop_caches)
		damaged = extract(archive, damaged, folder)

	restored, rebuilt, left_out = [], [], []
	for day in sorted(known | set(damaged)):
		target = folder / f"{day}_sponsorTimes.csv"
		for candidate in (args.repairs / target.name if args.repairs else None, loose.get(day)):
			if candidate and candidate.is_file() and candidate.stat().st_size == stored[day][0] and copy(candidate, target) == stored[day]:
				restored.append(day)
				log(f"{month}: {day} is damaged in the old archive, restored from {candidate}")
				break
		else:
			target.unlink(missing_ok=True)
			if day in config["rebuilt"]:
				source = args.repairs / f"{day}_sponsorTimes_REBUILT.csv" if args.repairs else None
				if not source or not source.is_file():
					raise Held(f"{day} is to be rebuilt, but its REBUILT file isn't in --repairs yet")
				if copy(source, folder / source.name)[0] != source.stat().st_size:
					stop(f"{source} changed while it was being copied")
				rebuilt.append(day)
				continue
			if day not in config["leave_out"]:
				raise Held(f"{day} is damaged and there is no copy that matches")
			left_out.append(day)
	for day in extra:
		if copy(loose[day], folder / loose[day].name)[0] != loose[day].stat().st_size:
			stop(f"{loose[day]} changed while it was being copied")

	notes = [f"{day}: {text}" for day, text in sorted(config["notes"].items()) if day.startswith(month)]
	notes += [RESTORED.format(day) for day in restored]
	notes += [REBUILT.format(day, config["rebuilt"][day]) for day in rebuilt]
	flags = {"--damaged-day": left_out, "--rebuilt-day": rebuilt, "--extra-day": extra, "--note": notes}
	return [part for flag, values in flags.items() for value in values for part in (flag, value)]


def convert(month, archive, args, config):
	name = f"sponsorTimes_{month}-IL.7z"
	folder, out, done = args.work / month / "csvs", args.work / month / "out", args.work / "done"
	plan, built = args.work / month / "unpacked.json", out / name
	report_name = f"{name}.report.json"

	if not built.exists():
		if not plan.exists():
			if folder.exists():
				log(f"{month}: starting the unpacking again")
				clear_csvs(folder, args.work)
			try:
				flags = unpack(month, archive, args, config, folder)
			except Held:
				if folder.exists():
					clear_csvs(folder, args.work)
				raise
			# written last, so that it only exists if everything was unpacked
			temporary = plan.with_suffix(".tmp")
			temporary.write_text(json.dumps(flags))
			temporary.rename(plan)
		command = [sys.executable, args.packer, month, "--source", folder, "--out", out, "--old-archive", archive, *json.loads(plan.read_text())]
		for clock in args.free_before:
			command += ["--free-before", clock]
		if (out / f"{name}.part").exists():
			command.append("--resume")
		if subprocess.run([str(c) for c in command]).returncode != 0 or not built.exists():
			stop(f"packing {month} failed. Everything has been left in {args.work / month}")

	report = json.loads((out / report_name).read_text())
	if not report["days"] or not all(day["ok"] for day in report["days"].values()):
		stop(f"the report for {month} doesn't say that every day matched")
	copying, final = args.dest / f"{name}.copying", args.dest / name
	log(f"{month}: copying {built.stat().st_size / 1e9:.2f} GB to {args.dest}")
	copy(built, copying)
	drop_cache(copying, args.drop_caches)
	if sha256_file(copying) != report["sha256"]:
		stop(f"the copy of {name} on {args.dest} doesn't match. It is still called .copying")
	copy(out / report_name, args.dest / report_name)
	copying.rename(final)

	if folder.exists():
		clear_csvs(folder, args.work)
	done.mkdir(exist_ok=True)
	(out / report_name).rename(done / report_name)
	built.rename(done / name)
	log(f"{month}: DONE. {len(report['days'])} days, {final.stat().st_size / 1e9:.2f} GB (was {archive.stat().st_size / 1e9:.2f} GB)")


def finished(month, dest):
	final = dest / f"sponsorTimes_{month}-IL.7z"
	if not final.exists():
		return False
	try:
		return json.loads(Path(f"{final}.report.json").read_text())["size"] == final.stat().st_size
	except (OSError, ValueError, KeyError):
		stop(f"{final} exists, but its report is absent or unreadable")


def main():
	parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
	for option in ("--archives", "--loose", "--dest", "--work", "--config"):
		parser.add_argument(option, type=Path, required=True)
	parser.add_argument("--repairs", type=Path, help="folder of good CSVs for damaged days")
	parser.add_argument("--only", action="append", metavar="YYYY-MM", help="convert only this month (can be repeated)")
	parser.add_argument("--free-before", action="append", default=[], metavar="HH:MM", help="passed on to pack_month.py")
	parser.add_argument("--spare-gb", type=float, default=40)
	parser.add_argument("--drop-caches", action="store_true", help="clear the whole disk cache before reading a copy back (needs sudo). Use this if --dest is a network drive")
	parser.add_argument("--same-disk", action="store_true", help="allow --work to be on the same disk as the archives")
	parser.add_argument("--packer", type=Path, default=Path(__file__).resolve().parent / "pack_month.py", help=argparse.SUPPRESS)
	args = parser.parse_args()

	if not pack.SEVEN_ZIP:
		sys.exit("7-Zip isn't installed")
	originals = [p for p in (args.archives, args.loose, args.repairs) if p]
	for path in (*originals, args.dest, args.work):
		if not path.is_dir():
			sys.exit(f"{path} isn't there. Is the disk mounted?")
	work = args.work.resolve()
	for path in (*originals, args.dest):
		if work == path.resolve() or work in path.resolve().parents or path.resolve() in work.parents:
			if path != args.repairs:
				sys.exit(f"--work has to be separate from {path}")
	if args.repairs and args.repairs.resolve() in (work, *work.parents):
		sys.exit("--work has to be separate from --repairs")
	if args.dest.resolve() in [p.resolve() for p in originals]:
		sys.exit("--dest has to be a folder of its own")
	if not args.same_disk and args.work.stat().st_dev in (args.archives.stat().st_dev, args.dest.stat().st_dev):
		sys.exit("--work is on the same disk as the archives. Is the SSD mounted?")

	config = {"damaged_days": [], "leave_out": [], "rebuilt": {}, "extra_days": [], "notes": {}}
	loaded = json.loads(args.config.read_text())
	if set(loaded) - set(config):
		sys.exit(f"unknown keys in {args.config}: {sorted(set(loaded) - set(config))}")
	config.update(loaded)
	pack.LOG = args.work / "convert.log"

	archives = {}
	for path in args.archives.glob("sponsorTimes_*.7z"):
		if found := re.fullmatch(r"sponsorTimes_(\d{4}-\d{2})\.7z", path.name):
			archives[found[1]] = path
	months = sorted(args.only or archives, reverse=True)
	if absent := set(months) - set(archives):
		sys.exit(f"no archive for {sorted(absent)}")

	held = {}
	for month in months:
		if (args.work / "STOP").exists():
			log("Found the STOP file, so stopping here")
			break
		if finished(month, args.dest):
			continue
		try:
			convert(month, archives[month], args, config)
		except Held as reason:
			held[month] = str(reason)
			log(f"{month}: HELD. {reason}")
	left = [m for m in months if not finished(m, args.dest)]
	log(f"{len(months) - len(left)} of {len(months)} months converted. Held: {', '.join(held) or 'none'}")
	(args.work / "held.json").write_text(json.dumps(held, indent="\t"))
	sys.exit(2 if left else 0)


if __name__ == "__main__":
	main()
