#!/usr/bin/env bash
# KuaiRand only. Prepares the input of the team's shared experiment (steps 3-7):
#   bash scripts/04_prepare_input.sh
#
# The KuaiRand cleaning job (data-ingestion submission) wrote the likes as "user_id,video_id,unix_seconds".
# The shared code reads "user_id <TAB> item_id <TAB> timestamp", so this step copies the likes into
# $BASE/clean with tabs instead of commas. It is a map-only Hadoop Streaming job: each map task converts its own
# part of the input and writes it straight to HDFS (no reducer, nothing is sorted), so it scales like the other
# jobs. No record is changed or dropped; the timestamps stay in seconds (TIME_UNIT=s in scripts/run_kuairand.sh).

# Load the shared settings: CLEAN_LIKES (input), BASE and OUT (output under $OUT/clean), LOGS, streaming_jar.
export DATASET=${DATASET:-kuairand}     # KuaiRand folders in 00_config.sh
source "$(dirname "$0")/00_config.sh"
set -eu

# The cleaned likes must exist; they come from the data-ingestion step (Job 2, CleanDriver).
hdfs dfs -test -e "$CLEAN_LIKES/_SUCCESS" \
  || { echo "ERROR: no cleaned likes in $CLEAN_LIKES (run the KuaiRand ingestion first, or set CLEAN_LIKES=...)"; exit 1; }

# Find the Hadoop Streaming jar (its place differs between clusters; the helper is in 00_config.sh).
SJAR=$(streaming_jar) || { echo "ERROR: hadoop-streaming jar not found; set STREAMING_JAR=<path>"; exit 1; }

# Remove an older copy first: a MapReduce job refuses to write into an existing output folder.
hdfs dfs -rm -r -f -skipTrash "$OUT/clean" > /dev/null 2>&1 || true
hdfs dfs -mkdir -p "$BASE"

# The map-only job. mapreduce.job.reduces=0 means there is no shuffle and no reducer: the mapper's lines are the
# output. -files ships to_tsv.py to every task. stream.non.zero.exit.is.failure stops the job on a Python error.
hadoop jar "$SJAR" \
  -D mapreduce.job.name="kuairand-prepare-tsv" -D mapreduce.job.reduces=0 \
  -D stream.non.zero.exit.is.failure=true \
  -files "$PROJECT/python/to_tsv.py" \
  -input "$CLEAN_LIKES" -output "$OUT/clean" \
  -mapper "${PYTHON:-python3} to_tsv.py" 2>&1 | tee "$LOGS/kuairand_r0_prepare.log"

# Check: the copy must have exactly as many lines as the cleaned likes (182,382 in the ingestion report).
IN_LINES=$(hdfs dfs -cat "$CLEAN_LIKES/part-*" | wc -l)
OUT_LINES=$(hdfs dfs -cat "$OUT/clean/part-*" | wc -l)
echo "== cleaned likes: $IN_LINES lines; tab-separated copy in $OUT/clean: $OUT_LINES lines"
[ "$IN_LINES" -eq "$OUT_LINES" ] || { echo "ERROR: the line counts differ"; exit 1; }
hdfs dfs -cat "$OUT/clean/part-*" | head -n 3 || true
