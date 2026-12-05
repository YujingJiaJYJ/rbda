#!/usr/bin/env bash
# KuaiRand only, extra analysis: the same experiment on KuaiRand-27K (27,285 users; the proposal lists it "if needed").
#   bash scripts/10_kuairand_27k.sh            (after scripts/run_kuairand.sh, which builds the jar)
#
# KuaiRand-1K is a uniform sample of 1,000 of these users, so 27K tests whether the 1K conclusions only reflect the
# small sample (Section 4 of the report: too few users to separate the methods).
#   1. ingest   the 9.9 GB archive is streamed from Zenodo straight into HDFS: only the log files are kept (the video
#               feature tables are not needed), each one gzip-compressed (Hadoop reads .gz input directly), and the
#               MD5 of the downloaded bytes is checked against the published one. Nothing is stored on the master's
#               disk. HDFS needs about 5 GB (x replication).
#   2. clean    Hadoop Streaming job with python/signal_map.py (SIGNAL=is_like) and signal_reduce.py: the rules of the
#               KuaiRand like cleaning job (on 1K it reproduces the 182,382 cleaned likes line for line), output
#               already tab-separated, time in seconds.
#   3. steps 3-7 and the tests, unchanged: scripts/05_recommend.sh, 06_collect_rec.sh, significance.py
#   4. the same with a 1-day recent-popularity window, and the video-freshness statistics of 27K
# Results: results/rec_kuairand27k/ and results/rec_kuairand27k_recent1d/ (same files as the 1K run, plus
# significance.csv), results/item_freshness_27k.csv.
# Steps that already finished are skipped (REPLACE=1 redoes them).

export DATASET=${DATASET:-kuairand}     # KuaiRand folders in 00_config.sh
source "$(dirname "$0")/00_config.sh"
set -eu
HERE="$(dirname "$0")"
URL27="https://zenodo.org/records/10439422/files/KuaiRand-27K.tar.gz?download=1"
MD5_27="3e3c799a24e2d23a4d2c757fbf9adf59"            # published on kuairand.com
B27=${B27:-$BASE/k27}                                  # HDFS folder of everything 27K
RAW27=$B27/raw/logs
SJAR=$(streaming_jar) || { echo "ERROR: hadoop-streaming jar not found; set STREAMING_JAR=<path>"; exit 1; }
export TIME_UNIT=s RECENT_DAYS=${RECENT_DAYS:-7}

# 1. ingest: one pass over the download; tar runs the --to-command once per log file (name in $TAR_FILENAME)
if [ "${REPLACE:-0}" = "1" ] || ! hdfs dfs -test -e "$RAW27/_DONE"; then
  hdfs dfs -rm -r -f -skipTrash "$RAW27" > /dev/null 2>&1 || true
  hdfs dfs -mkdir -p "$RAW27"
  export RAW27
  curl -sS -L --retry 5 "$URL27" \
    | tee >(md5sum | cut -c1-32 > "$LOGS/kuairand27k_md5.txt") \
    | tar -xz --wildcards 'KuaiRand-27K/data/log_*' \
          --to-command='gzip -c | hdfs dfs -put -f - "$RAW27/$(basename "$TAR_FILENAME").gz"'
  sleep 2
  [ "$(cat "$LOGS/kuairand27k_md5.txt")" = "$MD5_27" ] || { echo "ERROR: MD5 mismatch, download damaged"; exit 1; }
  hdfs dfs -touchz "$RAW27/_DONE"
fi
hdfs dfs -ls -h "$RAW27"

# 2. clean: likes "user \t video \t seconds", duplicates removed
if [ "${REPLACE:-0}" = "1" ] || ! hdfs dfs -test -e "$B27/clean/_SUCCESS"; then
  hdfs dfs -rm -r -f -skipTrash "$B27/clean" > /dev/null 2>&1 || true
  hadoop jar "$SJAR" \
    -D mapreduce.job.name="kuairand27k-clean-likes" -D mapreduce.job.reduces=8 \
    -D stream.non.zero.exit.is.failure=true \
    -files "$PROJECT/python/signal_map.py,$PROJECT/python/signal_reduce.py" \
    -cmdenv SIGNAL=is_like \
    -input "$RAW27/*.gz" -output "$B27/clean" \
    -mapper "${PYTHON:-python3} signal_map.py" -reducer "${PYTHON:-python3} signal_reduce.py" \
    2>&1 | tee "$LOGS/kuairand27k_r0_clean.log"
fi
echo "== KuaiRand-27K likes: $(hdfs dfs -cat "$B27/clean/part-*" | wc -l)"

# 3. steps 3-7 with the team's code, then the tests
DATASET=kuairand27k INPUT=$B27/clean REC=$B27/rec bash "$HERE/05_recommend.sh"
DATASET=kuairand27k REC=$B27/rec bash "$HERE/06_collect_rec.sh"
# 4. the 1-day recent-popularity window (the best window on 1K, scripts/07_recent_window.sh); users, targets and the
#    ItemCF lists are the same as in step 3, only recent popularity changes
DATASET=kuairand27k_recent1d INPUT=$B27/clean REC=$B27/rec_recent1d RECENT_DAYS=1 bash "$HERE/05_recommend.sh"
DATASET=kuairand27k_recent1d REC=$B27/rec_recent1d bash "$HERE/06_collect_rec.sh"
bash "$HERE/09_tests.sh"                               # also writes results/item_freshness_27k.csv
