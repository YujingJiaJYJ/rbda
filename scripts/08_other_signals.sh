#!/usr/bin/env bash
# KuaiRand only, extra analysis: does ItemCF fail because likes are too sparse?
#   bash scripts/08_other_signals.sh            (after scripts/run_kuairand.sh)
#
# The proposal uses likes as the positive signal of KuaiRand (182,382 likes, 1.6% of the views). The raw logs also
# flag long views (long_view, about 3.1 million) and clicks (is_click, about 4.4 million). For each signal in SIGNALS
# (default: long_view is_click) this script
#   1. builds the positives from the raw logs in HDFS with a Hadoop Streaming job (python/signal_map.py and
#      python/signal_reduce.py: the rules of the like cleaning job, duplicates removed, time in seconds,
#      tab-separated, so no prepare step is needed), and
#   2. runs the unchanged steps 3-7 on them (scripts/05_recommend.sh and 06_collect_rec.sh) with the KuaiRand
#      settings, into its own HDFS folder ($BASE/rec_<signal>) and result folder (results/rec_kuairand_<signal>).
# The cutoff, the users and the targets are those of the new signal, so the runs are a different experiment, not a
# re-scoring of the like experiment; they were added after the main run and are exploratory.

export DATASET=${DATASET:-kuairand}     # KuaiRand folders in 00_config.sh
source "$(dirname "$0")/00_config.sh"
set -eu
HERE="$(dirname "$0")"
RAW_LOGS=${RAW_LOGS:-/user/$USER/kuairand/raw/logs}     # the three raw log files of the ingestion step
hdfs dfs -test -d "$RAW_LOGS" || { echo "ERROR: no raw logs in $RAW_LOGS (set RAW_LOGS=...)"; exit 1; }
SJAR=$(streaming_jar) || { echo "ERROR: hadoop-streaming jar not found; set STREAMING_JAR=<path>"; exit 1; }
export TIME_UNIT=s RECENT_DAYS=7

for s in ${SIGNALS:-long_view is_click}; do
  echo "######## signal $s"
  IN=$BASE/clean_$s
  if [ "${REPLACE:-0}" = "1" ] || ! hdfs dfs -test -e "$IN/_SUCCESS"; then
    hdfs dfs -rm -r -f -skipTrash "$IN" > /dev/null 2>&1 || true
    hadoop jar "$SJAR" \
      -D mapreduce.job.name="kuairand-signal-$s" -D mapreduce.job.reduces=4 \
      -D stream.non.zero.exit.is.failure=true \
      -files "$PROJECT/python/signal_map.py,$PROJECT/python/signal_reduce.py" \
      -cmdenv SIGNAL="$s" \
      -input "$RAW_LOGS" -output "$IN" \
      -mapper "${PYTHON:-python3} signal_map.py" -reducer "${PYTHON:-python3} signal_reduce.py" \
      2>&1 | tee "$LOGS/kuairand_${s}_r0_signal.log"
  fi
  echo "== $s positives: $(hdfs dfs -cat "$IN/part-*" | wc -l)"
  DATASET=kuairand_$s INPUT=$IN REC=$BASE/rec_$s bash "$HERE/05_recommend.sh"
  DATASET=kuairand_$s REC=$BASE/rec_$s bash "$HERE/06_collect_rec.sh"
done

# One table over the like run and these runs (significance.csv of each run comes from scripts/09_tests.sh).
bash "$HERE/09_tests.sh"
${PYTHON:-python3} "$PROJECT/python/other_signals_summary.py" "$RESULTS/other_signals.csv" "$RESULTS/rec_kuairand" \
  $(for s in ${SIGNALS:-long_view is_click}; do echo "$RESULTS/rec_kuairand_$s"; done)
