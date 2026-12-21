LOCKFILE="/tmp/daily_task.lock"

# Check if lock file exists
if [ -f $LOCKFILE ]; then
  echo "Job is already running."
  exit 1
else
  # Create lock file
  touch $LOCKFILE

  # Make sure to delete the lock file when the script exits
  trap "rm -f $LOCKFILE" EXIT

  # The task depends on the NAS. Mount it if a reboot or network reset left it unavailable.
  if ! mountpoint -q /mnt/WhiteBox; then
    /home/james/Desktop/mount.sh
  fi

  if ! mountpoint -q /mnt/WhiteBox; then
    echo "WhiteBox NAS is not mounted; aborting daily task." >&2
    exit 1
  fi

  cd /home/james/Stuff/SponsorBlock
  /usr/bin/python3 daily_task.py

  # Job done, lock file will be deleted by trap
fi
