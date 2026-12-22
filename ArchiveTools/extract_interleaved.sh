#!/usr/bin/env bash
#
# Unpack an interleaved SponsorBlock archive (sponsorTimes_YYYY-MM-IL.7z) into the original
# CSVs, on Linux or Mac. extract_interleaved.py does the same, and also works on Windows.
#
#   bash extract_interleaved.sh sponsorTimes_2026-11-IL.7z              every day
#   bash extract_interleaved.sh sponsorTimes_2026-11-IL.7z 2026-11-17   one day
#
# The CSVs go into a folder next to the archive, with the same name as the archive. Each one
# is checked against the SHA-256 stored in the archive. A recent month needs over 200 GB.
#
# Needs 7-Zip: the 7zip or p7zip-full package on Linux, or "brew install sevenzip" on Mac.

set -u -o pipefail
export LC_ALL=C

fail() { echo "$*" >&2; exit 1; }

[ $# -eq 1 ] || [ $# -eq 2 ] || fail "Usage: bash extract_interleaved.sh ARCHIVE.7z [YYYY-MM-DD]"
archive=$1
day=${2:-}
[ -f "$archive" ] || fail "Can't find $archive"
case $archive in *.7z) ;; *) fail "The archive's name should end in .7z" ;; esac
if [ -n "$day" ]; then
	[[ $day =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || fail "The day should look like 2026-11-17, not $day"
fi
archive=$(cd "$(dirname "$archive")" && pwd)/$(basename "$archive")
folder=${archive%.7z}

sevenzip=$(command -v 7zz || command -v 7z || command -v 7za) || fail "Couldn't find 7-Zip. Please install it first."
if command -v sha256sum >/dev/null; then
	hash_file() { sha256sum < "$1" | cut -d' ' -f1; }
else
	hash_file() { shasum -a 256 < "$1" | cut -d' ' -f1; }
fi

checksums=$("$sevenzip" e -so "$archive" checksums.sha256 2>/dev/null) && [ -n "$checksums" ] ||
	fail "Couldn't read the checksums. This isn't an interleaved archive, or it is damaged."
[ -z "$day" ] || checksums=$(grep "  ${day}_" <<< "$checksums") || fail "The archive has no CSV for $day. Its README.txt lists any missing days."

while read -r _ name; do
	[[ $name =~ ^[A-Za-z0-9_.-]+\.csv$ ]] || fail "Unexpected name in the archive: $name"
	[ ! -e "$folder/$name" ] && [ ! -e "$folder/$name.part" ] || fail "$folder/$name already exists, or a .part of it does. Move or rename it first."
done <<< "$checksums"

listing=$("$sevenzip" l -slt "$archive") || fail "7-Zip couldn't open $archive. The download may be incomplete."
needed=$(tr -d '\r' <<< "$listing" | awk -v day="$day" '
	/^Path = /{ wanted = ($3 ~ ("^[0-9]+_" (day == "" ? "" : day "_") ".*[.]csv$")) }
	/^Size = /{ if (wanted) total += $3 }
	END { printf "%.0f", total / 1024 }')
free=$(df -Pk "$(dirname "$archive")" | awk 'NR == 2 { print $4 }')
# the pieces are joined and deleted one by one, so very little more than the CSVs' own size is used
[ "$free" -gt $((needed + 65536)) ] || fail "Not enough space: this needs $((needed / 1000000 + 1)) GB and there is $((free / 1000000)) GB free"

mkdir -p "$folder" || exit 1
pieces=$(mktemp -d "$folder/.pieces.XXXXXX") || exit 1
trap 'rm -rf "$pieces"' EXIT
trap 'exit 130' INT TERM

echo "Unpacking about $((needed / 1000000)) GB into $folder"
"$sevenzip" e -bso0 -o"$pieces" "$archive" "*_${day:+${day}_}*.csv" || fail "7-Zip reported a problem. The archive may be damaged."

bad=0
count=0
while read -r wanted name; do
	for piece in "$pieces"/*_"$name"; do
		cat "$piece" >> "$folder/$name.part" || fail "Couldn't write $folder/$name.part"
		rm "$piece"
	done
	if [ "$(hash_file "$folder/$name.part")" = "$wanted" ]; then
		mv "$folder/$name.part" "$folder/$name" && echo "$name matches its checksum"
		count=$((count + 1))
	else
		echo "$name does NOT match its checksum, and is still called .part" >&2
		bad=1
	fi
done <<< "$checksums"
[ $bad -eq 0 ] || exit 1
echo "Done. Files checked and matched: $count"
