#!/usr/bin/env python3
"""
Unpack an interleaved SponsorBlock archive (sponsorTimes_YYYY-MM-IL.7z) into the original CSVs.

	python3 extract_interleaved.py sponsorTimes_2026-11-IL.7z              every day
	python3 extract_interleaved.py sponsorTimes_2026-11-IL.7z 2026-11-17   one day

The CSVs go into a folder next to the archive, with the same name as the archive.
Each one is checked against the SHA-256 stored in the archive.

A month needs a lot of space: about 7 GB per day, so over 200 GB for a recent month.
One day needs only that day's space, but 7-Zip still reads through the archive to find it.

Needs Python 3.8 or later, and 7-Zip:
	Windows:  https://www.7-zip.org   (then use "python" or "py" instead of "python3")
	Mac:      brew install sevenzip
	Linux:    install the 7zip or p7zip-full package
"""

import hashlib
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

CHUNK = 4 * 1024 * 1024
PIECE_NAME = re.compile(r"(\d+)_([\w.-]+\.csv)")  # for example 0001_2026-11-17_sponsorTimes.csv


def find_7zip():
	for name in ("7zz", "7z", "7za"):
		if shutil.which(name):
			return shutil.which(name)
	for variable in ("ProgramFiles", "ProgramW6432", "ProgramFiles(x86)"):
		exe = Path(os.environ.get(variable, "")) / "7-Zip" / "7z.exe"
		if os.environ.get(variable) and exe.is_file():
			return str(exe)
	sys.exit("Couldn't find 7-Zip. Please install it first: https://www.7-zip.org")


def list_pieces(seven_zip, archive):
	"""Every piece in the archive, in the order it is stored: [(number, csv name, size)]"""
	result = subprocess.run([seven_zip, "l", "-slt", str(archive)], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
	if result.returncode != 0:
		sys.exit(f"7-Zip couldn't open {archive}. The download may be incomplete.")
	listing = result.stdout.decode("utf-8", "replace").replace("\r\n", "\n")
	pieces = []
	for path, size in re.findall(r"^Path = (.+)\nSize = (\d+)$", listing, re.M):
		match = PIECE_NAME.fullmatch(path)
		if match:
			pieces.append((int(match[1]), match[2], int(size)))
	if not pieces:
		sys.exit("This doesn't look like an interleaved archive. Try opening it in 7-Zip as normal.")
	last = {}
	for number, name, _ in pieces:
		if number != last.get(name, 0) + 1:
			sys.exit(f"The pieces of {name} are missing or out of order")
		last[name] = number
	return pieces


def read_checksums(seven_zip, archive):
	result = subprocess.run([seven_zip, "e", "-so", str(archive), "checksums.sha256"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
	lines = result.stdout.decode("utf-8", "replace").splitlines()
	checksums = {name: digest for digest, name in (line.split(None, 1) for line in lines if line.strip())}
	if result.returncode != 0 or not checksums:
		sys.exit("Couldn't read the checksums in the archive, so the files couldn't be checked. The archive may be damaged.")
	return checksums


def main():
	if len(sys.argv) not in (2, 3) or sys.argv[1] in ("-h", "--help"):
		sys.exit(__doc__)
	archive = Path(sys.argv[1]).resolve()
	day = sys.argv[2] if len(sys.argv) == 3 else None
	if day and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
		sys.exit(f"The day should look like 2026-11-17, not {day}")
	if not archive.is_file():
		sys.exit(f"Can't find {archive}")
	folder = archive.with_suffix("")
	if folder == archive:
		sys.exit("The archive's name should end in .7z")
	seven_zip = find_7zip()
	pieces = list_pieces(seven_zip, archive)
	checksums = read_checksums(seven_zip, archive)
	uneven = {name for _, name, _ in pieces} ^ set(checksums)
	if uneven:
		sys.exit("The archive's contents don't match its own list of files: " + ", ".join(sorted(uneven)))
	if day:
		pieces = [piece for piece in pieces if piece[1].startswith(day + "_")]
		if not pieces:
			sys.exit(f"The archive has no CSV for {day}. Its README.txt lists any missing days.")
	names = sorted({name for _, name, _ in pieces})
	if folder.exists() and not folder.is_dir():
		sys.exit(f"{folder} exists and isn't a folder. Move or rename it first.")
	for name in names:
		for path in (folder / name, folder / (name + ".part")):
			if path.exists():
				sys.exit(f"{path} already exists. Move or rename it first.")
	total = sum(size for _, _, size in pieces)
	free = shutil.disk_usage(archive.parent).free
	if free < total:
		sys.exit(f"Not enough space: this needs {total / 1e9:.1f} GB and there is {free / 1e9:.1f} GB free")
	folder.mkdir(exist_ok=True)
	print(f"Unpacking {len(names)} file{'s' if len(names) > 1 else ''}, {total / 1e9:.1f} GB, into {folder}")

	# 7-Zip streams the pieces in stored order, and each one is added to the end of its own CSV.
	# Files are called .part until they are complete and checked.
	outputs = {name: open(folder / (name + ".part"), "wb") for name in names}
	hashes = {name: hashlib.sha256() for name in names}
	wanted = f"*_{day}_*.csv" if day else "*.csv"
	stream = subprocess.Popen([seven_zip, "e", "-so", "-bd", str(archive), wanted], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
	started = shown = time.time()
	done = 0
	try:
		for _, name, size in pieces:
			while size:
				data = stream.stdout.read(min(size, CHUNK))
				if not data:
					sys.exit("\n7-Zip stopped early. The archive may be damaged; the .part files are incomplete.")
				outputs[name].write(data)
				hashes[name].update(data)
				size -= len(data)
				done += len(data)
				if time.time() - shown > 1:
					shown = time.time()
					left = (shown - started) * (total - done) / done / 60
					print(f"\r{100 * done / total:5.1f}%  {done / 1e9:.1f} of {total / 1e9:.1f} GB, about {left:.0f} min left   ", end="", flush=True)
		if stream.stdout.read(1) or stream.wait() != 0:
			sys.exit("\n7-Zip reported a problem. The .part files may be wrong.")
	finally:
		stream.kill()
		for f in outputs.values():
			f.close()

	print(f"\r100.0%  unpacked in {(time.time() - started) / 60:.1f} min" + " " * 30)
	bad = []
	for name in names:
		if hashes[name].hexdigest() != checksums[name]:
			bad.append(name)
		else:
			(folder / (name + ".part")).rename(folder / name)
	if bad:
		sys.exit("These files don't match their checksums, and are still called .part: " + ", ".join(bad))
	print(f"Done. All {len(names)} match their checksums." if len(names) > 1 else "Done. It matches its checksum.")


if __name__ == "__main__":
	try:
		main()
	except KeyboardInterrupt:
		sys.exit("\nStopped. The .part files are incomplete.")
