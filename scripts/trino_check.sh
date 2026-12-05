#!/usr/bin/env bash
# Checks everything the experiment needs besides MapReduce, and saves the Trino settings that work in ~/.rbda_trino
# (scripts/05_recommend.sh reads them). Run it once before scripts/05_recommend.sh:   bash scripts/trino_check.sh
# Optional: INPUT=<HDFS folder of cleaned interactions> to test reading another dataset's folder.
source "$(dirname "$0")/00_config.sh"
INPUT=${INPUT:-$OUT/clean}
ok=1
T=""; command -v timeout > /dev/null 2>&1 && T="timeout 60"

echo "== 1. Python on this machine"
${PYTHON:-python3} -c 'import sys; print("   python", sys.version.split()[0])' \
  || { echo "   ${PYTHON:-python3} not found; set PYTHON=<python 3 command>"; ok=0; }

echo "== 2. Hadoop Streaming (runs the Python MapReduce jobs)"
if SJ=$(streaming_jar); then echo "   $SJ"; else echo "   not found: ask for its path and set STREAMING_JAR=<path>"; ok=0; fi

echo "== 3. Trino command"
if CLI=$(trino_cli); then echo "   $CLI"; else
  echo "   no trino command found. If your course gives a command or a server address, rerun with"
  echo "   TRINO='<command>' bash scripts/trino_check.sh   or   TRINO_SERVER=<host:port> bash scripts/trino_check.sh"
  exit 1
fi

echo "== 4. Trino server"
SERVER=""
try_server() {                      # try_server [server]: 0 if "SELECT 1" works
  local s=() out
  [ -n "$1" ] && s=(--server "$1")
  out=$($T $CLI ${s[@]+"${s[@]}"} --output-format TSV --execute "SELECT 1" 2>&1)
  [ "$(echo "$out" | tail -1)" = "1" ] && return 0
  echo "   ${1:-default settings}: $(echo "$out" | grep -v '^\s*$' | tail -1 | cut -c1-150)"
  return 1
}
FOUND=0
for s in "${TRINO_SERVER:-}" "" "localhost:8060" "localhost:8080" "$(hostname -f 2>/dev/null):8060" \
         "$(hostname -f 2>/dev/null):8080"; do
  if try_server "$s"; then SERVER=$s; FOUND=1; break; fi
done
[ $FOUND = 1 ] || { echo "   no Trino server answered; ask for the server address (host:port) and rerun with TRINO_SERVER=..."; exit 1; }
if [ -n "$SERVER" ]; then echo "   works with: $SERVER"; else echo "   works with the default server of the command"; fi
S=(); [ -n "$SERVER" ] && S=(--server "$SERVER")
q() { $T $CLI ${S[@]+"${S[@]}"} --output-format TSV --execute "$1" 2>&1; }

echo "== 5. Catalogs (the experiment uses one with the Hive connector, usually \"hive\")"
q "SHOW CATALOGS" | sed 's/^/   /'
CAT=$TRINO_CATALOG
q "SHOW CATALOGS" | grep -qx "$CAT" || { echo "   catalog $CAT not listed; rerun with TRINO_CATALOG=<one of the above>"; exit 1; }

echo "== 6. Your schema ($CAT.$TRINO_SCHEMA)"
SCHEMA=$TRINO_SCHEMA
out=$(q "CREATE SCHEMA IF NOT EXISTS $CAT.$SCHEMA")
if [ -n "$out" ] && ! q "SHOW SCHEMAS FROM $CAT" | grep -qx "$SCHEMA"; then
  echo "   could not create it: $(echo "$out" | tail -1 | cut -c1-200)"
  echo "   existing schemas:"; q "SHOW SCHEMAS FROM $CAT" | sed 's/^/     /'
  echo "   rerun with TRINO_SCHEMA=<a schema you may use> (for example the one your course told you to use)"
  exit 1
fi
echo "   ready"

echo "== 7. Reading your cleaned data from HDFS ($INPUT)"
URI=$(hdfs_uri "$INPUT")
TBL="rbda_check_$(printf %s "$URI" | md5sum | cut -c1-8)"          # external table: reads the folder, never deletes it
out=$(q "CREATE TABLE IF NOT EXISTS $CAT.$SCHEMA.$TBL (line varchar) WITH (external_location = '$URI', format = 'TEXTFILE')")
[ -n "$out" ] && echo "   $(echo "$out" | tail -1 | cut -c1-200)"
n=$(q "SELECT count(*) FROM $CAT.$SCHEMA.$TBL" | tail -1)
if [[ "$n" =~ ^[0-9]+$ ]] && [ "$n" -gt 0 ]; then
  echo "   $n lines read (hdfs: $(hdfs dfs -cat "$INPUT/part-*" 2>/dev/null | wc -l) lines)"
else
  echo "   could not read the folder: $n"
  echo "   If it says 'Permission denied', Trino's server user cannot read your HDFS folders. Making them readable:"
  echo "     hdfs dfs -chmod o+x /user/$USER /user/$USER/rbda_project $BASE && hdfs dfs -chmod -R o+rx $OUT"
  ok=0
fi

{
  echo "# written by scripts/trino_check.sh on $(date)"
  echo "TRINO=\"$CLI\""
  echo "TRINO_SERVER=\"$SERVER\""
  echo "TRINO_CATALOG=\"$CAT\""
  echo "TRINO_SCHEMA=\"$SCHEMA\""
} > "$HOME/.rbda_trino"
echo
if [ $ok = 1 ]; then echo "All checks passed. Settings saved in ~/.rbda_trino. Next: bash scripts/05_recommend.sh"
else echo "Some checks failed (see above). Settings saved in ~/.rbda_trino; fix the failed items, then rerun this check."; fi
