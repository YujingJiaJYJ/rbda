#!/usr/bin/env bash
# Steps 3-6 of the team proposal on the cleaned interactions ("user \t item \t timestamp"), with the proposal's tools:
#   3. chronological split                         MapReduce job R1 (Java)
#   4. popularity and ItemCF models                MapReduce jobs R2-R4 (Java)
#   5. eligible users and their histories          Trino (trino/*.sql)
#   6. top-20 recommendations, per-user metrics    Python MapReduce: Hadoop Streaming jobs R6a, R6b (python/*.py)
# Step 7 (evaluation in Python, CSV files) is scripts/06_collect_rec.sh. Logs: logs/<dataset>_r*.log.
# Rerunning skips steps that already finished (REPLACE=1 reruns all of them).
#
# The same script runs on any dataset cleaned into the team's common format. For another dataset, for example:
#   DATASET=movielens INPUT=/user/$USER/movielens/clean REC=/user/$USER/movielens/rec bash scripts/05_recommend.sh
#   DATASET=kuairand  INPUT=... REC=... RECENT_DAYS=7 TIME_UNIT=ms bash scripts/05_recommend.sh
# MovieLens only: MOVIES=<movies.csv on this machine> [GENRE_SEED=42] groups the movies by one random genre each
# (python/movielens_genres.py) for pop_group / itemcf_group; scripts/06_collect_rec.sh then adds titles and genres.
# Trino settings come from ~/.rbda_trino (written by scripts/trino_check.sh) or TRINO_SERVER / TRINO_SCHEMA.
source "$(dirname "$0")/00_config.sh"
set -eu
need_jar

DATASET=${DATASET:-yelp}
INPUT=${INPUT:-$OUT/clean}            # cleaned positive interactions: user \t item \t timestamp
REC=${REC:-$BASE/rec}                 # every output of this step goes under this HDFS folder
RECENT_DAYS=${RECENT_DAYS:-30}        # window of recent popularity before t* (7 for KuaiRand)
TIME_UNIT=${TIME_UNIT:-s}             # s or ms: unit of the timestamps
MIN_TRAIN=${MIN_TRAIN:-10}            # eligible users: at least this many distinct training items
NEIGHBORS=${NEIGHBORS:-200}           # ItemCF: neighbours kept per item
COOC_MAX=${COOC_MAX:-100}             # ItemCF: most recent training items per user used for co-occurrence
REDUCERS=${REDUCERS:-8}
PYTHON=${PYTHON:-python3}             # Python on the cluster nodes (Hadoop Streaming)
HS=1,3,5,10
echo "== dataset $DATASET: input $INPUT, outputs in $REC"

COMMON="-D rec.time.unit=$TIME_UNIT -D rec.recent.days=$RECENT_DAYS -D rec.min.train=$MIN_TRAIN -D rec.hs=$HS
        -D rec.k=20 -D rec.neighbors=$NEIGHBORS -D rec.cooc.max=$COOC_MAX -D rec.pop.list=2000"
BIG="-D mapreduce.job.reduces=$REDUCERS -D mapreduce.map.output.compress=true"   # compress the shuffle only;
# job outputs stay plain text, so they can be split across many map tasks and read by the next steps
CASCADE=1                             # once a step reruns, all later steps rerun too (they depend on it)

# Optional extra signals (Yelp): the cleaned tips extend each user's history (method itemcf_tips), the cleaned
# check-ins give a check-in popularity baseline (pop_checkin). Found automatically for Yelp; another dataset can
# pass TIPS=<folder of user \t item \t time> or CHECKINS=<folder of item \t time>; "none" switches one off.
TIPS=${TIPS:-}; CHECKINS=${CHECKINS:-}
if [ -z "$TIPS" ] && [ "$DATASET" = "yelp" ] && hdfs dfs -test -e "$OUT/tip_clean/_SUCCESS"; then TIPS=$OUT/tip_clean; fi
if [ -z "$CHECKINS" ] && [ "$DATASET" = "yelp" ] && hdfs dfs -test -e "$OUT/checkin_clean/_SUCCESS"; then CHECKINS=$OUT/checkin_clean; fi
[ "$TIPS" = "none" ] && TIPS=""
[ "$CHECKINS" = "none" ] && CHECKINS=""
echo "== tips: ${TIPS:-off}   check-ins: ${CHECKINS:-off}"

# Settings stamp: if the settings or the code changed since the last run, everything is redone
# The stamp covers the shared core code only: the Java jobs, the SQL and the seven core Python files below.
# Dataset-specific helpers in python/ (movielens_genres.py, the KuaiRand extras) are left out, so adding one does
# not make every other dataset rerun; the core list gives the same stamp as the original team code.
CORE_PY="evaluate join_map join_reduce reclib recommend_map recommend_reduce render_sql"
PYSRC=(); for f in $CORE_PY; do PYSRC+=("$PROJECT/python/$f.py"); done
CORE_JAVA="CutoffJob PopularityJob RecUtil SimilarityJob UserJob"   # ToEpoch.java (MovieLens cleaning) is left out
JSRC=(); for f in $CORE_JAVA; do JSRC+=("$PROJECT/java/src/rec/$f.java"); done
CODE_MD5=$(cat "${JSRC[@]}" "${PYSRC[@]}" "$PROJECT"/trino/*.sql | md5sum | cut -c1-32)
SETTINGS="$(echo $COMMON) input=$INPUT tips=$TIPS checkins=$CHECKINS groups=${ITEM_GROUPS:-auto} code=$CODE_MD5"
OLD=$(hdfs dfs -cat "$REC/settings.txt" 2>/dev/null || true)
if [ -n "$OLD" ] && [ "$OLD" != "$SETTINGS" ] && [ "${REPLACE:-0}" != "1" ]; then
  echo "== settings or code changed since the last run in $REC: rerunning every step"
  REPLACE=1
fi
hdfs dfs -mkdir -p "$REC"
echo "$SETTINGS" | hdfs dfs -put -f - "$REC/settings.txt"
printf 'dataset=%s\nrecent_days=%s\ntime_unit=%s\n' "$DATASET" "$RECENT_DAYS" "$TIME_UNIT" | hdfs dfs -put -f - "$REC/run_info.txt"
# outputs of the earlier, all-Java version of this step (no longer used)
hdfs dfs -rm -r -f -skipTrash "$REC/users" "$REC/summary" > /dev/null 2>&1 || true
rm -f "$LOGS/${DATASET}_r5_join.log" "$LOGS/${DATASET}_r6_evaluate.log" "$LOGS/${DATASET}_r7_summary.log"

# ---- Step 3 (MapReduce R1): cutoff t* = the end of the day by which 90% of the interactions happened
job "${DATASET}_r1_cutoff" "$REC/cutoff" rec.CutoffJob $COMMON -D rec.split.quantile=0.9 "$INPUT"
CUTOFF=$(hdfs dfs -cat "$REC/cutoff/part-*" | awk -F'\t' '$1 == "cutoff_ts" {print $2}')
[ -n "$CUTOFF" ] || { echo "ERROR: no cutoff found in $REC/cutoff"; exit 1; }
echo "== cutoff t* = $CUTOFF ($(hdfs dfs -cat "$REC/cutoff/part-*" | awk -F'\t' '$1 == "cutoff_date" {print $2}'))"

# ---- Step 4 (MapReduce R2-R4): models from the training period only
# R2: per user, the distinct training items (co-occurrence lists, one popularity event per user-item pair)
job "${DATASET}_r2_users" "$REC/train_lists" rec.UserJob $COMMON $BIG -D rec.cutoff="$CUTOFF" "$INPUT"
# R3: all-time and recent popularity (distinct users per item before t*), check-in popularity, item statistics
job "${DATASET}_r3_popularity" "$REC/popularity" rec.PopularityJob $COMMON -D rec.cutoff="$CUTOFF" "$REC/train_lists" $CHECKINS
# R4: ItemCF similarities: co-occurrence (stripes + combiner) -> cosine -> top-N neighbours per item
job "${DATASET}_r4_similarity" "$REC/similarity" rec.SimilarityJob $COMMON $BIG "$REC/train_lists" "$REC/popularity"

# Optional method pop_group: popularity within the user's group of items. For Yelp the group is the business's
# city (city|state), taken from the cleaned business table. Another dataset can pass its own HDFS folder of
# "item \t group" lines with ITEM_GROUPS=<folder>; ITEM_GROUPS=none switches the method off.
ITEM_GROUPS=${ITEM_GROUPS:-}
MOVIES=${MOVIES:-}; GENRE_SEED=${GENRE_SEED:-42}
if [ -z "$ITEM_GROUPS" ] && [ "$DATASET" = "movielens" ] && [ -n "$MOVIES" ]; then   # MovieLens: one random genre per movie
  [ -f "$MOVIES" ] || { echo "ERROR: MOVIES=$MOVIES not found (local movies.csv)"; exit 1; }
  MOVIES=$(cd "$(dirname "$MOVIES")" && pwd)/$(basename "$MOVIES")
  hdfs dfs -rm -r -f -skipTrash "$REC/groups" > /dev/null 2>&1 || true
  hdfs dfs -mkdir -p "$REC/groups"
  $PYTHON "$PROJECT/python/movielens_genres.py" groups "$MOVIES" --random --seed "$GENRE_SEED" | hdfs dfs -put -f - "$REC/groups/part-00000"
  printf 'movies=%s\ngenre_seed=%s\n' "$MOVIES" "$GENRE_SEED" | hdfs dfs -put -f - "$REC/movielens_meta.txt"
  ITEM_GROUPS=$REC/groups
fi
if [ -z "$ITEM_GROUPS" ] && [ "$DATASET" = "yelp" ] && hdfs dfs -test -e "$OUT/business_clean/_SUCCESS"; then
  if [ "${REPLACE:-0}" = "1" ] || ! hdfs dfs -test -e "$REC/groups/part-00000"; then
    hdfs dfs -rm -r -f -skipTrash "$REC/groups" > /dev/null 2>&1 || true
    hdfs dfs -mkdir -p "$REC/groups"
    hdfs dfs -cat "$OUT/business_clean/part-*" \
      | awk -F'\t' '$3 != "\\N" && $4 != "\\N" {print $1 "\t" $3 "|" $4}' \
      | hdfs dfs -put -f - "$REC/groups/part-00000"
  fi
  ITEM_GROUPS=$REC/groups
fi
[ "$ITEM_GROUPS" = "none" ] && ITEM_GROUPS=""
echo "== same-group popularity: ${ITEM_GROUPS:-off}"

# ---- Step 5 (Trino): eligible users (10+ training items, 1+ eligible target) and their histories.
# Eligible targets: test items absent from the user's training history and present in the training catalog.
if should_run "${DATASET}_r5_trino" "$REC/selected"; then
  TS=ts; [ "$TIME_UNIT" = "ms" ] && TS="ts / 1000"
  SQLDIR=$(mktemp -d)
  INPUT_URI=$(hdfs_uri "$INPUT"); TIPS_URI=""; [ -n "$TIPS" ] && TIPS_URI=$(hdfs_uri "$TIPS")
  DS=$(echo "$DATASET" | tr 'A-Z' 'a-z' | tr -c 'a-z0-9_\n' '_')          # table names: <dataset>_in_<folder code>
  IN_TABLE="${DS}_in_$(printf %s "$INPUT_URI" | md5sum | cut -c1-8)"
  TIPS_TABLE="${DS}_tips_$(printf %s "$TIPS_URI" | md5sum | cut -c1-8)"
  VARS=(SCHEMA="$TRINO_CATALOG.$TRINO_SCHEMA" IN_TABLE="$IN_TABLE" TIPS_TABLE="$TIPS_TABLE" INPUT_URI="$INPUT_URI"
        TIPS_URI="$TIPS_URI" CUTOFF="$CUTOFF" MIN_TRAIN="$MIN_TRAIN" MAXH=10 TS="$TS")
  $PYTHON "$PROJECT/python/render_sql.py" "$PROJECT/trino/create_tables.sql" "$SQLDIR/create.sql" "${VARS[@]}"
  $PYTHON "$PROJECT/python/render_sql.py" "$PROJECT/trino/select_users.sql" "$SQLDIR/select.sql" "${VARS[@]}"
  cp "$SQLDIR/create.sql" "$LOGS/${DATASET}_r5_create_tables.sql"; cp "$SQLDIR/select.sql" "$LOGS/${DATASET}_r5_select_users.sql"
  TLOG="$LOGS/${DATASET}_r5_trino.log"
  {
    echo "== Trino: tables over $INPUT${TIPS:+ and $TIPS} in schema $TRINO_CATALOG.$TRINO_SCHEMA; lines read:"
    trino_sql "$SQLDIR/create.sql"
  } 2>&1 | tee "$TLOG" || { echo "ERROR: Trino could not create the tables (log: $TLOG). Run: bash scripts/trino_check.sh"; exit 1; }
  echo "== Trino: selecting users (output to $REC/selected)" | tee -a "$TLOG"
  trino_sql "$SQLDIR/select.sql" 2>> "$TLOG" > "$SQLDIR/selected.tsv" \
    || { tail -20 "$TLOG"; echo "ERROR: the Trino query failed (log: $TLOG)"; exit 1; }
  hdfs dfs -mkdir -p "$REC/selected"
  hdfs dfs -put -f "$SQLDIR/selected.tsv" "$REC/selected/part-00000"
  hdfs dfs -touchz "$REC/selected/_SUCCESS"
  rm -rf "$SQLDIR"
fi
ELIGIBLE=$(hdfs dfs -cat "$REC/selected/part-*" | awk -F'\t' '$1 == "U" && $4 == "1"' | wc -l)
echo "== eligible users: $ELIGIBLE (users with $MIN_TRAIN+ training items: $(hdfs dfs -cat "$REC/selected/part-*" | grep -c '^U'))"
if [ "$ELIGIBLE" -eq 0 ]; then
  echo "ERROR: no eligible users ($MIN_TRAIN+ training items and 1+ eligible target). Check the input, the cutoff above,"
  echo "       and $LOGS/${DATASET}_r5_trino.log."
  exit 1
fi

# ---- Step 6 (Python MapReduce, Hadoop Streaming): recommendations and per-user metrics
SJAR=$(streaming_jar) || { echo "ERROR: hadoop-streaming jar not found; set STREAMING_JAR=<path of hadoop-streaming*.jar>"; exit 1; }
PY="$PROJECT/python"
sjob() {                               # sjob <name> <output folder> <streaming options...>
  local name=$1 out=$2 app; shift 2
  should_run "$name" "$out" || return 0
  if ! hadoop jar "$SJAR" "$@" -output "$out" 2>&1 | tee "$LOGS/$name.log"; then
    app=$(grep -o 'application_[0-9]*_[0-9]*' "$LOGS/$name.log" | head -1 || true)
    echo "ERROR: $name failed. The Python error from the task logs (yarn logs -applicationId $app):"
    if [ -n "$app" ]; then yarn logs -applicationId "$app" 2>/dev/null | grep -B 2 -A 15 'Traceback' | head -40 || true; fi
    exit 1
  fi
}
FAST="-D mapreduce.map.maxattempts=2 -D mapreduce.reduce.maxattempts=2"   # a Python error fails the job quickly
# R6a: join each eligible user's history (and tip) items with those items' neighbour lists (keyed by item)
sjob "${DATASET}_r6a_join" "$REC/joined" \
  -D mapreduce.job.name="rec-R6a-join-histories-neighbours" -D mapreduce.job.reduces="$REDUCERS" \
  -D stream.non.zero.exit.is.failure=true $FAST \
  -files "$PY/join_map.py,$PY/join_reduce.py,$PY/reclib.py" \
  -input "$REC/selected" -input "$REC/similarity" \
  -mapper "$PYTHON join_map.py" -reducer "$PYTHON join_reduce.py"
# R6b: top-20 lists of every method for h = 1, 3, 5, 10 and per-user Recall@20 / NDCG@20 (keyed by user)
SIDE="$(hdfs_uri "$REC/popularity/part-r-00000")#popularity.txt"     # single reducer: one file
if [ -n "$ITEM_GROUPS" ]; then                                        # the group file(s) as one side file
  GSRC=$ITEM_GROUPS; hdfs dfs -test -d "$ITEM_GROUPS" && GSRC="$ITEM_GROUPS/*"
  hdfs dfs -cat "$GSRC" | hdfs dfs -put -f - "$REC/groups_side.txt"
  SIDE="$SIDE,$(hdfs_uri "$REC/groups_side.txt")#groups.txt"
fi
if [ "$DATASET" = "movielens" ]; then   # MovieLens: groups are used by R6b only, so new groups rerun R6b alone
  R6_STAMP="groups=none"; [ -n "$ITEM_GROUPS" ] && R6_STAMP="groups=$(hdfs dfs -cat "$REC/groups_side.txt" | md5sum | cut -c1-32)"
  OLD6=$(hdfs dfs -cat "$REC/settings_r6.txt" 2>/dev/null || true)
  if [ -n "$OLD6" ] && [ "$OLD6" != "$R6_STAMP" ]; then
    echo "== movie groups changed since the last run: rerunning R6b"
    hdfs dfs -rm -r -f -skipTrash "$REC/metrics" > /dev/null 2>&1 || true
  fi
fi
sjob "${DATASET}_r6b_recommend" "$REC/metrics" \
  -D mapreduce.job.name="rec-R6b-recommend-evaluate" -D mapreduce.job.reduces="$REDUCERS" \
  -D stream.non.zero.exit.is.failure=true $FAST \
  -files "$PY/recommend_map.py,$PY/recommend_reduce.py,$PY/reclib.py,$SIDE" \
  -cmdenv REC_K=20 -cmdenv REC_HS="$HS" -cmdenv REC_POP_LIST=2000 -cmdenv REC_TIPS="$([ -n "$TIPS" ] && echo 1 || echo 0)" \
  -input "$REC/selected" -input "$REC/joined" \
  -mapper "$PYTHON recommend_map.py" -reducer "$PYTHON recommend_reduce.py"

if [ "$DATASET" = "movielens" ]; then echo "$R6_STAMP" | hdfs dfs -put -f - "$REC/settings_r6.txt"; fi

echo
echo "== per-user results: $(hdfs dfs -cat "$REC/metrics/part-*" | grep -c '^M') lines in $REC/metrics"
echo "Next: bash scripts/06_collect_rec.sh   (step 7: evaluation in Python, CSV files for the report and Tableau)"
