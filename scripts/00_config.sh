#!/usr/bin/env bash
# Settings shared by every step. Source it; do not run it directly:   source scripts/00_config.sh
# Edit BASE if your course uses a different HDFS folder.
set -o pipefail

# Default folders, chosen by DATASET (each dataset can still override any of them, e.g. INPUT=... REC=...).
case "${DATASET:-yelp}" in
  kuairand*)
    # KuaiRand (scripts/run_kuairand.sh and 04/07-10 set DATASET=kuairand...):
    #   CLEAN_LIKES  output of the data-ingestion step (Job 2 of the KuaiRand ingestion code): one like per line,
    #                "user_id,video_id,unix_seconds", comma-separated, no header (/user/<you>/kuairand/clean/likes)
    #   BASE         HDFS folder of this experiment: $BASE/clean (tab-separated copy of the likes, written by
    #                scripts/04_prepare_input.sh; the shared scripts read $OUT/clean by default) and $BASE/rec (every
    #                output of steps 3-6)
    export CLEAN_LIKES=${CLEAN_LIKES:-/user/$USER/kuairand/clean/likes}
    export BASE=${BASE:-/user/$USER/rbda_project/kuairand}
    export OUT=$BASE
    ;;
  *)
    # Yelp (the default; MovieLens and Amazon pass INPUT=... and REC=..., so these folders are not used for them):
    #   cluster disk:  ~/rbda_project/yelp_mr (code)   ~/rbda_project/yelp_download (the Yelp archive)
    #   HDFS:          /user/<you>/rbda_project/yelp/raw (input)   /user/<you>/rbda_project/yelp/out (job outputs)
    export BASE=${BASE:-/user/$USER/rbda_project/yelp}
    export DOWNLOAD=${DOWNLOAD:-$HOME/rbda_project/yelp_download}
    export RAW_REVIEW=$BASE/raw/review/yelp_academic_dataset_review.json
    export RAW_BUSINESS=$BASE/raw/business/yelp_academic_dataset_business.json
    export RAW_TIP=$BASE/raw/tip/yelp_academic_dataset_tip.json
    export RAW_CHECKIN=$BASE/raw/checkin/yelp_academic_dataset_checkin.json
    export OUT=$BASE/out
    ;;
esac

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PROJECT="$(cd "$HERE/.." && pwd)"
export JAR="$PROJECT/rec-mr.jar"                 # built by scripts/00_build.sh
export LOGS="$PROJECT/logs"
export RESULTS="$PROJECT/results"
mkdir -p "$LOGS" "$RESULTS"

need_jar() {
  [ -f "$JAR" ] || { echo "rec-mr.jar not found: run  bash scripts/00_build.sh  first"; return 1; }
}

# Run one MapReduce job and save its log (with counters) as logs/<name>.log:
#   job <name> <output folder> <class> [-D key=value]... <input>...
# A job whose output already finished (_SUCCESS present) is skipped, so rerunning a step only runs the jobs that
# are new or did not finish. An unfinished output is deleted first. REPLACE=1 reruns every job of the step.
# With CASCADE=1 (set by 05_recommend.sh, whose jobs feed each other), once one job has run, every later job of the
# step runs too, so no job is ever skipped on top of a fresher input.
should_run() {                     # should_run <name> <output folder>: returns 1 if the step can be skipped
  local name=$1 out=$2
  if [ "${REPLACE:-0}" != "1" ] && ! { [ "${CASCADE:-0}" = "1" ] && [ "${JOB_RAN:-0}" = "1" ]; } \
     && hdfs dfs -test -e "$out/_SUCCESS"; then
    echo "== $name: already done, skipped (output $out; rerun with REPLACE=1 to recreate it)"
    return 1
  fi
  hdfs dfs -rm -r -f -skipTrash "$out" "${out}_hist" > /dev/null 2>&1 || true
  echo "== $name: running"
  JOB_RAN=1
  return 0
}
job() {
  local name=$1 out=$2; shift 2
  should_run "$name" "$out" || return 0
  hadoop jar "$JAR" "$@" "$out" 2>&1 | tee "$LOGS/$name.log"
}

# Hadoop Streaming (the Python MapReduce jobs of the experiment): the jar's place differs between clusters.
streaming_jar() {
  local j d
  for j in ${STREAMING_JAR:-} "${HADOOP_HOME:-/nonexistent}"/share/hadoop/tools/lib/hadoop-streaming*.jar \
           /usr/lib/hadoop/hadoop-streaming*.jar /usr/lib/hadoop-mapreduce/hadoop-streaming*.jar \
           /usr/lib/hadoop/share/hadoop/tools/lib/hadoop-streaming*.jar \
           /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming*.jar; do
    [ -f "$j" ] && { echo "$j"; return 0; }
  done
  for d in $(hadoop classpath 2>/dev/null | tr ':' '\n' | sed 's#/\*$##; s#/[^/]*\.jar$##' | sort -u); do
    for j in "$d"/hadoop-streaming*.jar "$d"/../tools/lib/hadoop-streaming*.jar; do
      [ -f "$j" ] && { echo "$j"; return 0; }
    done
  done
  j=$(find /usr/lib /usr/local /opt -name 'hadoop-streaming*.jar' 2>/dev/null | grep -v -e sources -e tests | head -1)
  [ -n "$j" ] && { echo "$j"; return 0; }
  return 1
}

# Trino (step 5 of the experiment). scripts/trino_check.sh finds the settings once and saves them in ~/.rbda_trino.
[ -f "$HOME/.rbda_trino" ] && source "$HOME/.rbda_trino"
export TRINO_CATALOG=${TRINO_CATALOG:-hive}
export TRINO_SCHEMA=${TRINO_SCHEMA:-$(echo "$USER" | tr 'A-Z' 'a-z' | tr -c 'a-z0-9_\n' '_')}
trino_cli() {
  local c
  if [ -n "${TRINO:-}" ]; then echo "$TRINO"; return 0; fi
  for c in trino trino-cli presto presto-cli; do
    command -v "$c" > /dev/null 2>&1 && { echo "$c"; return 0; }
  done
  for c in /usr/lib/trino/bin/trino-cli /usr/lib/trino/bin/trino /opt/trino/bin/trino /usr/local/bin/trino; do
    [ -x "$c" ] && { echo "$c"; return 0; }
  done
  return 1
}
trino_sql() {                      # trino_sql <file.sql>: runs its statements; query results go to stdout as TSV
  local cli server=()
  cli=$(trino_cli) || { echo "ERROR: no Trino command found; run  bash scripts/trino_check.sh" >&2; return 1; }
  [ -n "${TRINO_SERVER:-}" ] && server=(--server "$TRINO_SERVER")
  $cli ${server[@]+"${server[@]}"} --catalog "$TRINO_CATALOG" --output-format TSV --file "$1"
}
hdfs_uri() {                       # /user/x/... -> hdfs://namenode/user/x/... (Trino needs the full address)
  case "$1" in
    *://*) echo "$1" ;;
    *) local fs; fs=$(hdfs getconf -confKey fs.defaultFS 2>/dev/null); echo "${fs%/}$1" ;;
  esac
}

# Readable view of a column-statistics file (job P4): column, rows, missing+null+empty, bad type, distinct,
# min, median, max, mean
show_columns() {
  hdfs dfs -cat "$1/part-*" | sort -t$'\t' -k2,2 | awk -F'\t' '
    BEGIN {printf "%-16s %10s %9s %8s %9s %12s %12s %12s %12s\n", "column", "rows", "missing", "bad", "distinct", "min", "median", "max", "mean"}
    {printf "%-16s %10s %9s %8s %9s %12s %12s %12s %12s\n", $1, $4, $6+$7+$8, $9, $11, $12, $14, $16, $17}'
}
