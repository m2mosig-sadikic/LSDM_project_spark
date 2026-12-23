#!/usr/bin/env bash
# Q10 only: task_events parts 0-139, to get the requests of older tasks
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/task_events_history
for i in $(seq 0 139); do
  part=$(printf 'part-%05d-of-00500.csv.gz' "$i")
  gcloud storage cp --no-clobber "gs://clusterdata-2011-2/task_events/$part" data/task_events_history/
done
