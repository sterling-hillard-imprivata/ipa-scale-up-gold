#!/usr/bin/env bash
# Runs the test suite of each folder from inside it (the scripts import their siblings by name).
# Keeps going after a failure so every folder reports, then exits non-zero if any failed.
set -u
root=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
status=0
for dir in common synthetic snowflake_load; do
  echo "== $dir"
  (cd "$root/$dir" && python3 -B -m unittest discover) || status=1
done
echo "== README commands"
(cd "$root" && python3 -B -m unittest test_readme_commands) || status=1
exit $status
