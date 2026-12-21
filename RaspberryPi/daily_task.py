import os
import re
from pathlib import Path
from time import time, localtime
from sys import argv

force_update = "-force" in argv
TEMP_DIR = Path("./temp")
STALE_TEMP_FILE_RE = re.compile(
    r"^(?:temp_import_.*\.db(?:-(?:journal|wal|shm))?|\d{4}-\d{2}-\d{2}_segmentData_temp\.sqlite3(?:-(?:journal|wal|shm))?)$"
)

start_time = time()

def log(s):
	current_time = localtime()
	year   = str(current_time.tm_year).zfill(2)
	month  = str(current_time.tm_mon ).zfill(2)
	day    = str(current_time.tm_mday).zfill(2)
	hour   = str(current_time.tm_hour).zfill(2)
	minute = str(current_time.tm_min ).zfill(2)

	log_time = f"{year}-{month}-{day} {hour}:{minute}"
	print(s)
	with open("log.txt", "a") as f:
		f.write(f"{log_time} - {s}\n")


def cleanup_stale_temp_files():
	"""Remove recognised leftovers from an earlier interrupted conversion."""
	if not TEMP_DIR.exists():
		return

	removed_files = 0
	reclaimed_bytes = 0
	for path in TEMP_DIR.iterdir():
		if not path.is_file() or not STALE_TEMP_FILE_RE.fullmatch(path.name):
			continue
		try:
			size = path.stat().st_size
			path.unlink()
			removed_files += 1
			reclaimed_bytes += size
			log(f"Removed stale temporary file: {path} ({size / (1024 * 1024):.1f} MiB)")
		except OSError as exc:
			log(f"Warning: could not remove stale temporary file {path}: {exc}")

	if removed_files:
		log(f"Stale temp cleanup removed {removed_files} file(s), reclaiming {reclaimed_bytes / (1024 * 1024):.1f} MiB")
	else:
		log("Stale temp cleanup found no recognised temporary files.")

if __name__ == "__main__":
	current_time = localtime()
	year   = str(current_time.tm_year).zfill(2)
	month  = str(current_time.tm_mon ).zfill(2)
	day    = str(current_time.tm_mday).zfill(2)

	cleanup_stale_temp_files()

	if force_update:
		log("Force Update is enabled. Database will be downloaded and analysed even if it's out of date.")
	log("Updating Local Files..")
	if force_update:
		r1 = os.system("python3 update_local_files_compressed.py -force")
	else:
		r1 = os.system("python3 update_local_files_compressed.py")
	log(f"update_local_files_compressed result was {r1}")

	if r1 == 0:
		log("Generating Leaderboard..")
		r2 = os.system("python generate_leaderboard.py")
		log(f"generate_leaderboard result was {r2}")

		if r2 == 0:
			log("Updating PythonAnywhere..")
			r3 = os.system("python update_PA.py")
			log(f"update_PA result was {r3}")
			
			#if r3 == 0:
				#log("Uploading user data..")
				#r4 = os.system("python upload_user_data.py")
				#log(f"upload_user_data result was {r4}")

			os.rename("./download/sponsorTimes.csv", f"./download/{year}-{month}-{day}_sponsorTimes.csv")

			try:
				log("Converting csv to sql..")
				r4 = os.system(f"python convert_csv_to_sqlite.py ./download/{year}-{month}-{day}_sponsorTimes.csv")
				log(f"Conversion result: {r4}")
			finally:
				os.remove(f"./download/{year}-{month}-{day}_sponsorTimes.csv")

		else:
			log("Failed when running generate_leaderboard.py")
	else:
		log("Failed when running update_local_files_compressed.py")

	log(f"Total time taken for daily_task.py: {round(time()-start_time,1)}s")
