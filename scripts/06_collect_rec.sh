#!/usr/bin/env bash
# Step 7 of the team proposal (Python): evaluate and compare. Reads the outputs of scripts/05_recommend.sh and writes
# results/rec_<dataset>/*.csv with python/evaluate.py:
#   metrics.csv        per h and method: mean Recall@20 and NDCG@20, hit rate, popularity fallback, coverage (distinct
#                      items recommended and their share of the catalog), mean popularity of the recommended items
#   improvement.csv    ItemCF minus each baseline, with 95% paired bootstrap confidence intervals
#   switchover.csv     per baseline and metric: the smallest h at which ItemCF is reliably better (interval above 0)
#   segments.csv       results by user activity (distinct training items: 10-19, 20-49, 50-99, 100+)
#   dataset_stats.csv  cutoff, users, eligible users, excluded targets (repeat visits, outside the catalog), counters
#   top_items.csv      the 20 most popular items (all-time and recent); for Yelp with business name, city, state
# Every file has a "dataset" column, so the four datasets' files can be stacked in Tableau.
# Uses the same DATASET and REC settings as scripts/05_recommend.sh.
source "$(dirname "$0")/00_config.sh"
set -eu

DATASET=${DATASET:-yelp}
REC=${REC:-$BASE/rec}
PYTHON=${PYTHON:-python3}
DIR="$RESULTS/rec_$DATASET"
mkdir -p "$DIR"
RECENT_DAYS=$(hdfs dfs -cat "$REC/run_info.txt" 2>/dev/null | awk -F= '$1 == "recent_days" {print $2}')
hdfs dfs -test -e "$REC/metrics/_SUCCESS" || { echo "ERROR: no finished results in $REC/metrics: run scripts/05_recommend.sh first"; exit 1; }

TMP=$(mktemp -d)
hdfs dfs -cat "$REC/metrics/part-*" > "$TMP/metrics.tsv"
hdfs dfs -cat "$REC/selected/part-*" > "$TMP/users.tsv"
hdfs dfs -cat "$REC/cutoff/part-*" > "$TMP/cutoff.tsv"
hdfs dfs -cat "$REC/popularity/part-*" > "$TMP/popularity.tsv"
for step in r1_cutoff r2_users r3_popularity r4_similarity r6a_join r6b_recommend; do   # counters of group "rec"
  log="$LOGS/${DATASET}_$step.log"
  [ -f "$log" ] || continue
  awk '/^[[:space:]]+rec[[:space:]]*$/ {g=1; next}
       g && /=/ {gsub(/^[[:space:]]+/, ""); split($0, kv, "="); print kv[1] "\t" kv[2]; next}
       g {g=0}' "$log"
done > "$TMP/counters.tsv"
BUSINESS=()
if [ "$DATASET" = "yelp" ] && hdfs dfs -test -e "$OUT/business_clean/_SUCCESS"; then
  hdfs dfs -cat "$OUT/business_clean/part-*" > "$TMP/business.tsv"
  BUSINESS=(--business "$TMP/business.tsv")
fi

$PYTHON "$PROJECT/python/evaluate.py" --dataset "$DATASET" --out "$DIR" --metrics "$TMP/metrics.tsv" \
  --users "$TMP/users.tsv" --cutoff "$TMP/cutoff.tsv" --popularity "$TMP/popularity.tsv" \
  --counters "$TMP/counters.tsv" ${BUSINESS[@]+"${BUSINESS[@]}"} --recent-days "${RECENT_DAYS:-30}" \
  --k 20 --boot 1000 --seed 42

# MovieLens only: titles and the assigned genre (group of step 6, column "genres") in top_items.csv (python/movielens_genres.py).
# MOVIES=<movies.csv> here, or the one recorded by scripts/05_recommend.sh.
if [ "$DATASET" = "movielens" ]; then
  MOVIES=${MOVIES:-$(hdfs dfs -cat "$REC/movielens_meta.txt" 2>/dev/null | awk -F= '$1 == "movies" {print $2}')}
  if [ -n "$MOVIES" ] && [ -f "$MOVIES" ]; then
    GROUPS_OPT=()
    if hdfs dfs -cat "$REC/groups/part-*" > "$TMP/groups.tsv" 2>/dev/null && [ -s "$TMP/groups.tsv" ]; then
      GROUPS_OPT=(--groups "$TMP/groups.tsv")
    fi
    $PYTHON "$PROJECT/python/movielens_genres.py" names "$MOVIES" "$DIR/top_items.csv" ${GROUPS_OPT[@]+"${GROUPS_OPT[@]}"}
  else
    echo "== top_items.csv: no titles (pass MOVIES=<movies.csv> to add them)"
  fi
fi
rm -rf "$TMP"

echo
echo "Collected in $DIR:"
wc -l "$DIR"/*.csv
echo
echo "Download: tar -czf ~/rec_results_$DATASET.tar.gz -C $PROJECT results/rec_$DATASET logs   (then Download File)"
