#!/usr/bin/env bash
# MovieLens 32M only. Author: Yujing Jia (owner of the MovieLens dataset).
# Last step of the MovieLens data cleaning, before the team's shared experiment (steps 3-7):
#   bash scripts/00_build.sh                    (once: rec-mr.jar also holds movielens.ToEpoch)
#   bash scripts/04_prepare_movielens.sh
#
# The MovieLens cleaning job wrote the ratings with the time as a UTC date and a header line. The shared code reads
# "user <TAB> item <TAB> integer epoch seconds", so this map-only MapReduce job (java/src/movielens/ToEpoch.java)
# converts each line, drops the extra columns, and skips (and counts) the header and any unreadable line.
#
# Settings (environment variables, defaults in brackets):
#   CLEANED   HDFS folder of the cleaned ratings          [/user/$USER/movielens/cleaned]
#   EPOCH     HDFS output folder, the input of step 3     [/user/$USER/movielens/cleanEpoch]
#   USER_COL, ITEM_COL, TIME_COL   0-based columns of user, movie and time in CLEANED   [0, 1, 2]
# A finished output (with _SUCCESS) is skipped; REPLACE=1 converts again.

export DATASET=${DATASET:-movielens}
source "$(dirname "$0")/00_config.sh"
set -eu
need_jar

CLEANED=${CLEANED:-/user/$USER/movielens/cleaned}
EPOCH=${EPOCH:-/user/$USER/movielens/cleanEpoch}
hdfs dfs -test -d "$CLEANED" || { echo "ERROR: no cleaned ratings in $CLEANED (set CLEANED=...)"; exit 1; }

job movielens_r0_to_epoch "$EPOCH" movielens.ToEpoch \
  -D mapreduce.job.name="movielens-to-epoch" \
  -D user.col="${USER_COL:-0}" -D item.col="${ITEM_COL:-1}" -D time.col="${TIME_COL:-2}" \
  "$CLEANED"

echo "== converted lines (counters in $LOGS/movielens_r0_to_epoch.log):"
grep -E "lines_(converted|skipped)" "$LOGS/movielens_r0_to_epoch.log" 2>/dev/null || true
echo "== first lines of $EPOCH:"
hdfs dfs -cat "$EPOCH/part-*" | head -n 3 || true
echo "Next: MOVIES=<movies.csv> DATASET=movielens INPUT=$EPOCH REC=/user/$USER/movielens/rec bash scripts/05_recommend.sh"
