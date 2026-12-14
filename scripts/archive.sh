#!/usr/bin/env bash
# Archive raw snapshot day-files older than 90 days to a GitHub Release
# (one release per month, tag data-archive-YYYY-MM), then remove them
# from the working tree. Files are only deleted after a successful
# upload; on any failure they stay put and the next run retries.
# Requires: gh CLI authenticated via GH_TOKEN with contents:write.
set -u
cd "$(dirname "$0")/.." || exit 0
[ -d data/raw ] || exit 0

cutoff=$(date -u -d '90 days ago' +%F 2>/dev/null || date -u -v-90d +%F)
months=$(ls data/raw 2>/dev/null | sed -n 's/^\([0-9]\{4\}-[0-9]\{2\}\)-[0-9]\{2\}\.ndjson\(\.gz\)\?$/\1/p' | sort -u)

for month in $months; do
  # collect this month's files that are all older than the cutoff;
  # only archive a month once every day file in it is past retention
  files=""
  ready=1
  for f in data/raw/"$month"-*.ndjson data/raw/"$month"-*.ndjson.gz; do
    [ -e "$f" ] || continue
    day=$(basename "$f" | cut -c1-10)
    if [ "$day" \< "$cutoff" ]; then
      files="$files $f"
    else
      ready=0
    fi
  done
  [ "$ready" = "1" ] && [ -n "$files" ] || continue

  tarball="raw-$month.tar.gz"
  # shellcheck disable=SC2086
  if ! tar -czf "$tarball" $files; then
    echo "archive: tar failed for $month, keeping files"
    rm -f "$tarball"
    continue
  fi
  tag="data-archive-$month"
  if gh release view "$tag" >/dev/null 2>&1; then
    gh release upload "$tag" "$tarball" --clobber || { echo "archive: upload failed for $month, keeping files"; rm -f "$tarball"; continue; }
  else
    gh release create "$tag" "$tarball" \
      --title "Raw snapshots $month" \
      --notes "All-coin 15-minute snapshots for $month (data/raw day files, NDJSON). Archived after 90 days in the repository tree." \
      || { echo "archive: release create failed for $month, keeping files"; rm -f "$tarball"; continue; }
  fi
  bytes=$(stat -c%s "$tarball" 2>/dev/null || stat -f%z "$tarball")
  printf '{"month":"%s","tag":"%s","bytes":%s,"archivedAt":"%s"}\n' \
    "$month" "$tag" "$bytes" "$(date -u +%FT%TZ)" >> data/archive-index.ndjson
  # shellcheck disable=SC2086
  rm -f $files "$tarball"
  echo "archive: $month -> release $tag ($bytes bytes), removed from tree"
done
exit 0
