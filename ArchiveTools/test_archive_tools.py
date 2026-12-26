#!/usr/bin/env python3
"""
Round-trip and failure tests for pack_month.py and the two extraction scripts.
Uses small made-up CSVs in a temporary folder. Needs 7-Zip:

	python3 -m unittest test_archive_tools.py
"""

import hashlib
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SEVEN_ZIP = shutil.which("7zz") or shutil.which("7z")
# pieces are shrunk so that a small CSV still has many of them, across several batches
SHRUNK = "import sys; sys.path.insert(0, {here!r}); import pack_month as p; p.PIECE = 65536; p.BATCH_GROUPS = 4; {extra}; sys.argv = ['pack_month.py'] + sys.argv[1:]; p.main()"
MONTH = "2024-09"
DAYS = [f"{MONTH}-{d:02}" for d in (1, 2, 3, 5, 6)]  # the 4th was never captured


def run(*command):
	return subprocess.run([str(c) for c in command], capture_output=True, text=True)


class ArchiveTools(unittest.TestCase):
	def setUp(self):
		self.dir = Path(tempfile.mkdtemp())
		self.addCleanup(shutil.rmtree, self.dir)
		self.source, self.out = self.dir / "csvs", self.dir / "out"
		self.source.mkdir()
		rng = random.Random(1)
		rows = [f"{rng.getrandbits(64):016x},{rng.random()},{rng.getrandbits(128):032x}" for _ in range(20000)]
		self.csvs = {}
		for n, day in enumerate(DAYS):
			rows += [f"new{n}-{i},{rng.getrandbits(128):032x}" for i in range(200)]
			for _ in range(300):
				rows[rng.randrange(20000)] += str(n)
			path = self.source / f"{day}_sponsorTimes.csv"
			path.write_text("\n".join(rows) + "\n")
			if n == 2:  # a cut-off download, which has to be kept as it is
				path.write_bytes(path.read_bytes()[: 700_001])
			self.csvs[day] = path
		self.old = self.dir / f"sponsorTimes_{MONTH}.7z"
		self.assertEqual(run(SEVEN_ZIP, "a", self.old, *self.csvs.values()).returncode, 0)
		self.new = self.out / f"sponsorTimes_{MONTH}-IL.7z"

	def pack(self, *args, extra="pass", old=True):
		against = ["--old-archive", self.old] if old else ["--no-old-archive"]
		code = SHRUNK.format(here=str(HERE), extra=extra)
		return run(sys.executable, "-c", code, MONTH, "--source", self.source, "--out", self.out, "--min-free-gb", 1, *against, *args)

	def assertPacked(self, result):
		self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
		self.assertTrue(self.new.exists())
		self.assertFalse(Path(f"{self.new}.part").exists())

	def assertRefused(self, result, text):
		self.assertNotEqual(result.returncode, 0)
		self.assertIn(text, result.stdout)
		self.assertFalse(self.new.exists())

	def assertExtracts(self, *command, days=DAYS):
		folder = self.new.with_suffix("")
		result = run(*command)
		self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
		self.assertEqual(sorted(p.name for p in folder.iterdir()), [f"{d}_sponsorTimes.csv" for d in days])
		for day in days:
			self.assertEqual((folder / f"{day}_sponsorTimes.csv").read_bytes(), self.csvs[day].read_bytes())
		shutil.rmtree(folder)

	def test_round_trip(self):
		self.assertPacked(self.pack())
		self.assertExtracts(sys.executable, HERE / "extract_interleaved.py", self.new)
		self.assertExtracts(sys.executable, HERE / "extract_interleaved.py", self.new, DAYS[2], days=DAYS[2:3])
		self.assertExtracts("bash", HERE / "extract_interleaved.sh", self.new)
		self.assertExtracts("bash", HERE / "extract_interleaved.sh", self.new, DAYS[1], days=DAYS[1:2])
		readme = run(SEVEN_ZIP, "e", "-so", self.new, "README.txt").stdout
		self.assertIn("2024-09-04", readme)
		report = json.loads(Path(f"{self.new}.report.json").read_text())
		self.assertEqual(report["sha256"], hashlib.sha256(self.new.read_bytes()).hexdigest())
		self.assertTrue(all(d["ok"] and d["checked_against"] == "old archive CRC32" for d in report["days"].values()))

	def test_readme_command_works(self):
		self.assertPacked(self.pack())
		readme = run(SEVEN_ZIP, "e", "-so", self.new, "README.txt").stdout
		command = re.search(r"^  (7z e .*)$", readme, re.M)[1].replace("7z", SEVEN_ZIP, 1)
		subprocess.run(command, shell=True, check=True, cwd=self.out, stderr=subprocess.DEVNULL)
		self.assertEqual((self.out / self.csvs[DAYS[0]].name).read_bytes(), self.csvs[DAYS[0]].read_bytes())

	def test_absent_day_is_refused(self):
		self.csvs[DAYS[1]].unlink()
		self.assertRefused(self.pack(), DAYS[1])

	def test_damaged_day_is_left_out_and_named(self):
		self.assertPacked(self.pack("--damaged-day", DAYS[1]))
		self.assertExtracts(sys.executable, HERE / "extract_interleaved.py", self.new, days=[d for d in DAYS if d != DAYS[1]])
		self.assertIn("damaged, so they aren't here:\n  " + DAYS[1], run(SEVEN_ZIP, "e", "-so", self.new, "README.txt").stdout)

	def test_loose_day_has_to_be_named(self):
		loose = self.source / f"{MONTH}-30_sponsorTimes.csv"
		loose.write_bytes(self.csvs[DAYS[4]].read_bytes() + b"more\n")
		self.csvs[f"{MONTH}-30"] = loose
		self.assertRefused(self.pack(), f"{MONTH}-30")
		self.assertPacked(self.pack("--extra-day", f"{MONTH}-30"))
		self.assertExtracts(sys.executable, HERE / "extract_interleaved.py", self.new, days=DAYS + [f"{MONTH}-30"])

	def test_source_that_differs_from_the_old_archive(self):
		data = bytearray(self.csvs[DAYS[3]].read_bytes())
		data[500_000] ^= 1
		self.csvs[DAYS[3]].write_bytes(data)
		self.assertRefused(self.pack(), "DID NOT MATCH")
		self.assertTrue(Path(f"{self.new}.part").exists())

	def test_resume_after_a_batch(self):
		stop_early = "real = p.add; calls = []; p.add = lambda *a: (real(*a), calls.append(1), sys.exit(9) if len(calls) == 2 else None)"
		self.assertEqual(self.pack(extra=stop_early).returncode, 9)
		self.assertRefused(self.pack(), "--resume")
		result = self.pack("--resume")
		self.assertPacked(result)
		self.assertIn("Carrying on after piece 8/", result.stdout)
		self.assertExtracts(sys.executable, HERE / "extract_interleaved.py", self.new)

	def test_resume_after_packing(self):
		self.assertEqual(self.pack(extra="p.read_back = lambda *a: sys.exit(9)").returncode, 9)
		self.assertPacked(self.pack("--resume"))
		self.assertExtracts(sys.executable, HERE / "extract_interleaved.py", self.new)

	def test_waits_for_another_job(self):
		"""With a pretend clock: a batch isn't started just before 13:30, and is started well before it."""
		clock = "import datetime as d; now = [d.datetime(2026, 12, 25, {}, {})]; C = type('C', (d.datetime,), {{'now': classmethod(lambda c: now[0])}}); p.datetime = C; p.time.sleep = lambda s: now.__setitem__(0, now[0] + d.timedelta(seconds=s))"
		early = self.pack("--free-before", "13:30", "--free-before", "04:30", extra=clock.format(9, 0))
		self.assertPacked(early)
		self.assertNotIn("Waiting", early.stdout)
		self.new.unlink()
		late = self.pack("--free-before", "13:30", "--free-before", "04:30", extra=clock.format(13, 5))
		self.assertPacked(late)
		self.assertIn("Waiting until 13:31", late.stdout)
		self.assertExtracts(sys.executable, HERE / "extract_interleaved.py", self.new)

	def test_new_month_without_an_old_archive(self):
		self.assertPacked(self.pack(old=False))
		self.assertExtracts(sys.executable, HERE / "extract_interleaved.py", self.new)

	def test_damaged_download_is_reported(self):
		self.assertPacked(self.pack())
		data = bytearray(self.new.read_bytes())
		middle = len(data) // 2
		data[middle : middle + 8192] = bytes(8192)
		self.new.write_bytes(data)
		for command in ([sys.executable, HERE / "extract_interleaved.py"], ["bash", HERE / "extract_interleaved.sh"]):
			self.assertNotEqual(run(*command, self.new).returncode, 0)
			self.assertEqual(list(self.new.with_suffix("").glob("*.csv")), [])
			shutil.rmtree(self.new.with_suffix(""))

	def test_archive_that_lacks_checksums_or_a_day(self):
		for member, text in (("checksums.sha256", "checksums"), (f"*_{DAYS[0]}_*", DAYS[0])):
			shutil.rmtree(self.out, ignore_errors=True)
			self.assertPacked(self.pack())
			run(SEVEN_ZIP, "d", self.new, member)
			result = run(sys.executable, HERE / "extract_interleaved.py", self.new)
			self.assertNotEqual(result.returncode, 0)
			self.assertIn(text, result.stderr)
			self.assertNotEqual(run("bash", HERE / "extract_interleaved.sh", self.new).returncode, 0)

	def test_never_overwrites(self):
		self.assertPacked(self.pack())
		folder = self.new.with_suffix("")
		folder.mkdir()
		(folder / f"{DAYS[0]}_sponsorTimes.csv").write_text("mine")
		for command in ([sys.executable, HERE / "extract_interleaved.py"], ["bash", HERE / "extract_interleaved.sh"]):
			self.assertNotEqual(run(*command, self.new).returncode, 0)
			self.assertEqual([p.read_text() for p in folder.iterdir()], ["mine"])


if __name__ == "__main__":
	unittest.main()
