#!/bin/sh
set -u
ROOT="/media/movies"
STATE_DIR="/tmp/medic-state"
LOCK_DIR="/tmp/medic-watch.lock"
mkdir -p "$STATE_DIR"

# Recover stale lock if owner PID is dead
if ! mkdir "$LOCK_DIR" 2>/dev/null; then
if [ -f "$LOCK_DIR/pid" ]; then
old_pid=$(cat "$LOCK_DIR/pid" 2>/dev/null || true)
if [ -n "$old_pid" ] && ! kill -0 "$old_pid" 2>/dev/null; then
  rm -rf "$LOCK_DIR"
  mkdir "$LOCK_DIR" 2>/dev/null || exit 0
else
  exit 0
fi
else
exit 0
fi
fi
echo "$$" > "$LOCK_DIR/pid"
trap 'rm -rf "$LOCK_DIR" 2>/dev/null || true' EXIT INT TERM

is_valid_duration() {
d="$1"
[ -n "$d" ] || return 1
case "$d" in
N/A|n/a|0|0.000000) return 1 ;;
esac
awk -v v="$d" 'BEGIN { exit (v > 60) ? 0 : 1 }' 2>/dev/null
}

get_duration() {
ffprobe -v error -show_entries format=duration -of default=noprint_wrappers=1:nokey=1 "$1" 2>/dev/null | head -n 1 || true
}

file_sig() {
f="$1"
sz=$(wc -c < "$f" 2>/dev/null || echo 0)
mt=$(stat -c '%Y' "$f" 2>/dev/null || echo 0)
printf '%s-%s' "$sz" "$mt"
}

remux_bdmv_mkv() {
src="$1"
stage="$2"
rm -f "$stage"

if command -v mkvmerge >/dev/null 2>&1; then
if mkvmerge -o "$stage" "$src" >/dev/null 2>&1; then
  return 0
fi
rm -f "$stage"
fi

ffmpeg -hide_banner -loglevel error -fflags +genpts+igndts -i "$src" \
-map 0:v:0 -map 0:a? -c copy -max_muxing_queue_size 4096 "$stage"
}

process_file() {
f="$1"
case "$f" in
*.mkv) ;;
*) return 0 ;;
esac
case "$f" in
*.medic.tmp.mkv|*.bak|*.vidocq_clean.mkv|*.remux2.mkv) return 0 ;;
esac
[ -f "$f" ] || return 0

# Skip files modified in the last 60s (still copying/downloading)
now=$(date +%s)
mt=$(stat -c '%Y' "$f" 2>/dev/null || echo "$now")
[ $((now - mt)) -lt 60 ] && return 0

dur=$(get_duration "$f")
sig=$(file_sig "$f")
key=$(printf '%s' "$f" | cksum | awk '{print $1}')
sig_file="$STATE_DIR/$key.sig"

# Only skip if healthy AND unchanged
if is_valid_duration "$dur"; then
[ -f "$sig_file" ] && [ "$(cat "$sig_file" 2>/dev/null)" = "$sig" ] && return 0
printf '%s' "$sig" > "$sig_file"
return 0
fi

# Back off repeated failures on the same exact file signature for 10 min
fail_file="$STATE_DIR/$key.fail"
if [ -f "$fail_file" ]; then
last_fail_sig=$(awk 'NR==1{print $1}' "$fail_file" 2>/dev/null || true)
last_fail_ts=$(awk 'NR==2{print $1}' "$fail_file" 2>/dev/null || echo 0)
if [ "$last_fail_sig" = "$sig" ] && [ $((now - last_fail_ts)) -lt 600 ]; then
  return 0
fi
fi

stage="${f%.mkv}.medic.tmp.mkv"
if remux_bdmv_mkv "$f" "$stage"; then
new_dur=$(get_duration "$stage")
new_sz=$(wc -c < "$stage" 2>/dev/null || echo 0)
if is_valid_duration "$new_dur" && [ "$new_sz" -gt 10485760 ] && ffmpeg -v error -ss 00:01:00 -i "$stage" -frames:v 1 -f null - >/dev/null 2>&1; then
  mv -f "$stage" "$f"
  rm -f "$fail_file"
  printf '%s' "$(file_sig "$f")" > "$sig_file"
  printf '%s FIXED %s (dur=%s)\n' "$(date -Iseconds)" "$f" "$new_dur"
  return 0
fi
fi

rm -f "$stage"
printf '%s\n%s\n' "$sig" "$now" > "$fail_file"
printf '%s SKIP_BAD_REMUX %s (src_dur=%s)\n' "$(date -Iseconds)" "$f" "$dur" >&2
}

while true; do
find "$ROOT" -type f -name "*.mkv" ! -name "*.medic.tmp.mkv" ! -name "*.bak" 2>/dev/null | while IFS= read -r path; do
process_file "$path"
done
sleep 15
done
