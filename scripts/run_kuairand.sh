#!/usr/bin/env bash
# KuaiRand: steps 3-7 of the team proposal, with the team's shared code, in one command.
# Run on the NYU Dataproc master node from the code/ folder, after the KuaiRand ingestion (steps 1-2):
#   sed -i 's/\r$//' scripts/*.sh          (only if the files were edited on Windows)
#   bash scripts/run_kuairand.sh 2>&1 | tee run_kuairand.log
#
#   build      compile the shared Java MapReduce jobs into rec-mr.jar               scripts/00_build.sh
#   prepare    likes "user,video,seconds" -> "user \t video \t seconds" (map-only)   scripts/04_prepare_input.sh
#   check      Python, Hadoop Streaming and Trino work; Trino can read the prepared  scripts/trino_check.sh
#              input (the working Trino settings are saved in ~/.rbda_trino)
#   steps 3-6  cutoff, popularity, ItemCF (MapReduce); users (Trino); top-20 lists  scripts/05_recommend.sh
#   step 7     metrics, bootstrap intervals, switch-over, CSV files (Python)        scripts/06_collect_rec.sh
#   tests      t-test, Wilcoxon, sign test, McNemar, power; video freshness       scripts/09_tests.sh
# The six CSV files end up in results/rec_kuairand/.

set -euo pipefail
HERE="$(dirname "$0")"

# The KuaiRand settings of the shared scripts (every other setting keeps the team's default):
#   DATASET=kuairand  names the logs and the result folder, and is written into every CSV row
#   RECENT_DAYS=7     recent popularity counts the 7 days before t* (the proposal: "seven days for KuaiRand",
#                     because the whole log covers only one month)
#   TIME_UNIT=s       the cleaned likes hold Unix seconds (the ingestion converted time_ms to seconds)
export DATASET=kuairand
export RECENT_DAYS=7
export TIME_UNIT=s

echo "######## build";             bash "$HERE/00_build.sh"
echo "######## prepare input";     bash "$HERE/04_prepare_input.sh"
echo "######## check";             bash "$HERE/trino_check.sh"
echo "######## steps 3-6";         bash "$HERE/05_recommend.sh"
echo "######## step 7";            bash "$HERE/06_collect_rec.sh"
echo "######## tests";             bash "$HERE/09_tests.sh"
