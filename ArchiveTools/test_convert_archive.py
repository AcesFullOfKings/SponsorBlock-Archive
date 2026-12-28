#!/usr/bin/env python3
"""
Tests for convert_archive.py, with small made-up months. Needs 7-Zip:

	python3 -m unittest test_convert_archive.py
"""

import hashlib
import json
import random
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SEVEN_ZIP = shutil.which("7zz") or shutil.which("7z")
MONTHS = ("2025-10", "2025-11")


def run(*command):
	return subprocess.run([str(c) for c in command], capture_output=True, text=True)


class ConvertArchive(unittest.TestCase):
	def setUp(self):
		self.dir = Path(tempfile.mkdtemp())
		self.addCleanup(shutil.rmtree, self.dir)
		for name in ("archives", "loose", "dest", "work", "repairs", "made"):
			(self.dir / name).mkdir()
		rng = random.Random(2)
		rows = [f"{rng.getrandbits(128):032x}" for _ in range(20000)]
		self.csvs = {}
		for month in MONTHS:
			for number in (1, 2, 3):
				rows += [f"{rng.getrandbits(128):032x}" for _ in range(300)]
				path = self.dir / "made" / f"{month}-{number:02}_sponsorTimes.csv"
				path.write_text("\n".join(rows) + "\n")
				self.csvs[path.name[:10]] = path.read_bytes()
			self.archive(month, sorted((self.dir / "made").glob(f"{month}*")))
		packer = self.dir / "packer.py"
		packer.write_text(f"import sys; sys.path.insert(0, {str(HERE)!r}); import pack_month as p; p.PIECE = 65536; p.BATCH_GROUPS = 4; p.main()")
		self.packer = packer
		self.config = {}

	def archive(self, month, paths):
		self.assertEqual(run(SEVEN_ZIP, "a", "-ms=off", "-mx1", self.dir / "archives" / f"sponsorTimes_{month}.7z", *paths).returncode, 0)

	def damage(self, day):
		"""Zero part of one day's data. With -ms=off the days are stored one after another."""
		path = self.dir / "archives" / f"sponsorTimes_{day[:7]}.7z"
		data = bytearray(path.read_bytes())
		at = 32 + (len(data) - 32) * (2 * int(day[-2:]) - 1) // 6
		data[at : at + 4096] = bytes(4096)
		path.write_bytes(data)

	def convert(self, *args, script=None):
		(self.dir / "days.json").write_text(json.dumps(self.config))
		folders = [part for name in ("archives", "loose", "dest", "work", "repairs") for part in (f"--{name}", self.dir / name)]
		return run(sys.executable, *(script or [HERE / "convert_archive.py"]), *folders, "--config", self.dir / "days.json", "--packer", self.packer, "--spare-gb", 0.1, "--same-disk", *args)

	def originals(self):
		return {p: hashlib.sha256(p.read_bytes()).hexdigest() for name in ("archives", "loose", "repairs") for p in (self.dir / name).iterdir()}

	def assertConverted(self, month, days):
		final = self.dir / "dest" / f"sponsorTimes_{month}-IL.7z"
		self.assertTrue(final.exists())
		self.assertEqual((self.dir / "work/done" / final.name).read_bytes(), final.read_bytes())
		self.assertEqual(run(sys.executable, HERE / "extract_interleaved.py", final).returncode, 0)
		folder = final.with_suffix("")
		self.assertEqual(sorted(p.name[:10] for p in folder.iterdir()), days)
		for day in days:
			self.assertEqual((folder / f"{day}_sponsorTimes.csv").read_bytes(), self.csvs[day])
		shutil.rmtree(folder)
		self.assertEqual(list((self.dir / "work").rglob("*.csv")), [])

	def readme(self, month):
		return run(SEVEN_ZIP, "e", "-so", self.dir / "dest" / f"sponsorTimes_{month}-IL.7z", "README.txt").stdout

	def days(self, month):
		return [d for d in sorted(self.csvs) if d.startswith(month)]

	def test_newest_first_and_originals_untouched(self):
		before = self.originals()
		result = self.convert()
		self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
		for month in MONTHS:
			self.assertConverted(month, self.days(month))
		self.assertLess(result.stdout.index("2025-11: DONE"), result.stdout.index("2025-10: DONE"))
		self.assertEqual(self.originals(), before)
		self.assertNotIn("unpacking", self.convert().stdout)

	def test_extra_day_and_note(self):
		loose = self.dir / "loose/2025-11-30_sponsorTimes.csv"
		self.csvs["2025-11-30"] = self.csvs["2025-11-03"] + b"later\n"
		loose.write_bytes(self.csvs["2025-11-30"])
		result = self.convert()
		self.assertEqual(result.returncode, 2)
		self.assertIn("2025-11: HELD", result.stdout)
		self.assertConverted("2025-10", self.days("2025-10"))
		self.config = {"extra_days": ["2025-11-30"], "notes": {"2025-11-02": "this download was cut short"}}
		self.assertEqual(self.convert().returncode, 0)
		self.assertConverted("2025-11", self.days("2025-11"))
		self.assertIn("2025-11-02: this download was cut short", self.readme("2025-11"))
		self.assertTrue(loose.exists())

	def test_unknown_damage_holds_the_month(self):
		self.damage("2025-11-02")
		result = self.convert()
		self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
		self.assertIn("2025-11: HELD. 2025-11-02 is damaged", result.stdout)
		self.assertConverted("2025-10", self.days("2025-10"))
		self.assertFalse((self.dir / "dest/sponsorTimes_2025-11-IL.7z").exists())

	def test_damage_is_restored_from_a_matching_copy(self):
		self.damage("2025-11-02")
		self.damage("2025-10-01")
		wrong = bytearray(self.csvs["2025-11-02"])
		wrong[1000] ^= 1
		(self.dir / "repairs/2025-11-02_sponsorTimes.csv").write_bytes(wrong)
		(self.dir / "loose/2025-11-02_sponsorTimes.csv").write_bytes(self.csvs["2025-11-02"])
		(self.dir / "repairs/2025-10-01_sponsorTimes.csv").write_bytes(self.csvs["2025-10-01"])
		self.config = {"damaged_days": ["2025-10-01"]}
		before = self.originals()
		result = self.convert()
		self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
		for month in MONTHS:
			self.assertConverted(month, self.days(month))
		self.assertIn("2025-11-02 was damaged", self.readme("2025-11"))
		self.assertEqual(self.originals(), before)

	def test_damage_with_no_copy_is_left_out_if_allowed(self):
		self.damage("2025-11-02")
		self.config = {"damaged_days": ["2025-11-02"], "leave_out": ["2025-11-02"]}
		result = self.convert("--only", "2025-11")
		self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
		self.assertConverted("2025-11", ["2025-11-01", "2025-11-03"])
		self.assertIn("damaged, so they aren't here:\n  2025-11-02", self.readme("2025-11"))

	def test_rebuilt_day_is_labelled(self):
		self.damage("2025-11-02")
		self.config = {"damaged_days": ["2025-11-02"], "rebuilt": {"2025-11-02": "1.2%"}}
		self.assertIn("REBUILT file isn't in --repairs yet", self.convert("--only", "2025-11").stdout)
		name = "2025-11-02_sponsorTimes_REBUILT.csv"
		text = self.csvs["2025-11-02"][:-5000] + b"filled in\n"
		(self.dir / "repairs" / name).write_bytes(text)
		result = self.convert("--only", "2025-11")
		self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
		final = self.dir / "dest/sponsorTimes_2025-11-IL.7z"
		for command in ([sys.executable, HERE / "extract_interleaved.py"], ["bash", HERE / "extract_interleaved.sh"]):
			self.assertEqual(run(*command, final, "2025-11-02").returncode, 0)
			self.assertEqual({p.name: p.read_bytes() for p in final.with_suffix("").iterdir()}, {name: text})
			shutil.rmtree(final.with_suffix(""))
		readme = self.readme("2025-11")
		self.assertIn("NOT the original files, so don't treat them as separate data points:\n  2025-11-02", readme)
		self.assertIn("2025-11-02: about 1.2% of this file", readme)
		self.assertNotIn("aren't here", readme.split("2025-11-02")[0].split("30\n")[-1])
		report = json.loads(Path(f"{final}.report.json").read_text())
		self.assertEqual(report["rebuilt_days"], ["2025-11-02"])
		self.assertEqual(report["days"]["2025-11-02"]["checked_against"], "second read of the source CSV")
		self.assertEqual(list((self.dir / "work").rglob("*.csv")), [])

	def test_bad_copy_on_the_nas_stops_everything(self):
		patched = f"import sys; sys.path.insert(0, {str(HERE)!r}); import convert_archive as c; c.sha256_file = lambda p: 'wrong'; c.main()"
		result = self.convert(script=["-c", patched])
		self.assertEqual(result.returncode, 1)
		self.assertIn("doesn't match", result.stdout)
		self.assertEqual([p.name for p in (self.dir / "dest").iterdir()], ["sponsorTimes_2025-11-IL.7z.copying"])
		self.assertEqual(len(list((self.dir / "work/2025-11/csvs").iterdir())), 3)
		self.assertEqual(self.convert().returncode, 0)
		self.assertConverted("2025-11", self.days("2025-11"))

	def test_carries_on_after_being_stopped(self):
		working = self.packer.read_text()
		for broken in ("import sys; sys.exit(9)", working.replace("p.main()", "real = p.add; p.add = lambda *a: (real(*a), sys.exit(9)); p.main()")):
			self.packer.write_text(broken)
			self.assertEqual(self.convert().returncode, 1)
			self.assertEqual(len(list((self.dir / "work/2025-11/csvs").iterdir())), 3)
		self.packer.write_text(working)
		result = self.convert()
		self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
		self.assertNotIn("2025-11: unpacking", result.stdout)
		self.assertConverted("2025-11", self.days("2025-11"))

	def test_half_unpacked_month_starts_again(self):
		folder = self.dir / "work/2025-11/csvs"
		folder.mkdir(parents=True)
		(folder / "2025-11-01_sponsorTimes.csv").write_text("half")
		self.assertEqual(self.convert().returncode, 0)
		self.assertConverted("2025-11", self.days("2025-11"))

	def test_unexpected_file_is_never_deleted(self):
		folder = self.dir / "work/2025-11/csvs"
		folder.mkdir(parents=True)
		(folder / "precious.txt").write_text("mine")
		self.assertEqual(self.convert().returncode, 1)
		self.assertEqual((folder / "precious.txt").read_text(), "mine")

	def test_stop_file(self):
		(self.dir / "work/STOP").touch()
		self.assertIn("Found the STOP file", self.convert().stdout)
		self.assertEqual(list((self.dir / "dest").iterdir()), [])

	def test_work_inside_the_originals_is_refused(self):
		inside = self.dir / "loose/work"
		inside.mkdir()
		self.assertNotEqual(self.convert("--work", inside).returncode, 0)
		self.assertEqual(list(inside.iterdir()), [])


if __name__ == "__main__":
	unittest.main()
