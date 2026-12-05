#!/usr/bin/env bash
# KuaiRand addition to step 7: classical significance tests and the video-freshness statistics.
#   bash scripts/09_tests.sh        (run by scripts/run_kuairand.sh; run it again after 07/08 to cover their runs)
#
# For every finished run in HDFS (main run $BASE/rec, and if present $BASE/rec_recent<d>d, $BASE/rec_long_view,
# $BASE/rec_is_click, $BASE/k27/rec, $BASE/k27/rec_recent1d) it reads the per-user metrics of job R6b and writes
# results/rec_<dataset>/significance.csv
# (paired t-test, Wilcoxon signed-rank, sign test, McNemar, Holm adjustment, power; python/significance.py).
# It also writes results/item_freshness.csv from the prepared likes (python/item_freshness.py), and
# results/item_freshness_27k.csv once scripts/10_kuairand_27k.sh has run.

export DATASET=${DATASET:-kuairand}     # KuaiRand folders in 00_config.sh
source "$(dirname "$0")/00_config.sh"
set -eu
PYTHON=${PYTHON:-python3}

run_tests() {                          # run_tests <dataset name> <HDFS folder of the run>
  local name=$1 rec=$2
  hdfs dfs -test -e "$rec/metrics/_SUCCESS" || return 0
  mkdir -p "$RESULTS/rec_$name"
  hdfs dfs -cat "$rec/metrics/part-*" \
    | $PYTHON -c 'import sys; [sys.stdout.write(l) for l in sys.stdin if l.startswith("M\t")]' > "$RESULTS/rec_$name/.m.tsv"
  $PYTHON "$PROJECT/python/significance.py" "$RESULTS/rec_$name/.m.tsv" "$RESULTS/rec_$name/significance.csv" "$name"
  rm -f "$RESULTS/rec_$name/.m.tsv"
}

run_tests kuairand "$BASE/rec"
for d in 1 3 14; do run_tests "kuairand_recent${d}d" "$BASE/rec_recent${d}d"; done
for s in long_view is_click; do run_tests "kuairand_$s" "$BASE/rec_$s"; done
B27=${B27:-$BASE/k27}                                                # scripts/10_kuairand_27k.sh
run_tests kuairand27k "$B27/rec"
run_tests kuairand27k_recent1d "$B27/rec_recent1d"

CUTOFF=$(hdfs dfs -cat "$BASE/rec/cutoff/part-*" | awk -F'\t' '$1 == "cutoff_ts" {print $2}')
hdfs dfs -cat "$OUT/clean/part-*" | $PYTHON "$PROJECT/python/item_freshness.py" "$CUTOFF" > "$RESULTS/item_freshness.csv"
if hdfs dfs -test -e "$B27/rec/cutoff/_SUCCESS"; then
  CUT27=$(hdfs dfs -cat "$B27/rec/cutoff/part-*" | awk -F'\t' '$1 == "cutoff_ts" {print $2}')
  hdfs dfs -cat "$B27/clean/part-*" | $PYTHON "$PROJECT/python/item_freshness.py" "$CUT27" > "$RESULTS/item_freshness_27k.csv"
fi
echo "== written: $RESULTS/rec_*/significance.csv and $RESULTS/item_freshness*.csv"
