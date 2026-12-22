#!/usr/bin/env bash
set -euo pipefail

FIRST="140"   # first_part from lsdm_spark_groups.csv
LAST="149"    # last_part from lsdm_spark_groups.csv
: "${FIRST:?set FIRST in this script}" "${LAST:?set LAST in this script}"

BUCKET=gs://clusterdata-2011-2
cd "$(dirname "$0")/.."
mkdir -p data/{machine_events,job_events,task_events,task_usage}

gcloud storage cp "$BUCKET/schema.csv" data/
gcloud storage cp "$BUCKET/machine_events/part-00000-of-00001.csv.gz" data/machine_events/

for i in $(seq "$FIRST" "$LAST"); do
  part=$(printf 'part-%05d-of-00500.csv.gz' "$i")
  for table in job_events task_events task_usage; do
    gcloud storage cp "$BUCKET/$table/$part" "data/$table/"
  done
done