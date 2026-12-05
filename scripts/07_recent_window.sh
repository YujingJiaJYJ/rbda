#!/usr/bin/env bash
# KuaiRand only, extra analysis: how long should the recent-popularity window be?
#   bash scripts/07_recent_window.sh            (after scripts/run_kuairand.sh)
#
# The proposal fixes the window at 7 days for KuaiRand. Short videos may go out of fashion within days, so this step
# reruns the same experiment with other windows (WINDOWS, default 1, 3 and 14 days) and collects one table,
# results/recent_window.csv. Each window gets its own HDFS folder ($BASE/rec_recent<d>d) and its own result folder
# (results/rec_kuairand_recent<d>d), so the main run of the proposal (7 days, results/rec_kuairand) is not touched.
# Only recent popularity depends on the window: the cutoff, the users, the targets and ItemCF come out the same.
# The windows were chosen after the main run, so this is an exploratory check, not part of the planned comparison.

# Load the shared settings (BASE, PROJECT, RESULTS, PYTHON is optional).
export DATASET=${DATASET:-kuairand}     # KuaiRand folders in 00_config.sh
source "$(dirname "$0")/00_config.sh"
set -eu
HERE="$(dirname "$0")"

# The same KuaiRand settings as scripts/run_kuairand.sh, except the window.
export TIME_UNIT=s

# One full run (steps 3-7) per window. DATASET only names the logs, the result folder and the CSV rows.
for d in ${WINDOWS:-1 3 14}; do
  echo "######## recent popularity over $d days"
  DATASET=kuairand_recent${d}d REC=$BASE/rec_recent${d}d RECENT_DAYS=$d bash "$HERE/05_recommend.sh"
  DATASET=kuairand_recent${d}d REC=$BASE/rec_recent${d}d bash "$HERE/06_collect_rec.sh"
done

# One table over all windows, the 7-day main run included.
${PYTHON:-python3} "$PROJECT/python/recent_window_summary.py" "$RESULTS/recent_window.csv" \
  "$RESULTS/rec_kuairand" "$RESULTS"/rec_kuairand_recent*d
column -s, -t < "$RESULTS/recent_window.csv" | cut -c1-150
