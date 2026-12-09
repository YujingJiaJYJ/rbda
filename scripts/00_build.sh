#!/usr/bin/env bash
# Step 2 - Compile the Java MapReduce code into rec-mr.jar, against the cluster's own Hadoop libraries.
#   bash scripts/00_build.sh
source "$(dirname "$0")/00_config.sh"
set -eu

javac -version                                           # the cluster's Java compiler (Java 8 or newer)
rm -rf "$PROJECT/build" && mkdir -p "$PROJECT/build"
# --release 8: the classes run on any Java 8+ that the cluster's task nodes use, even if it is older than javac
javac --release 8 -encoding UTF-8 -cp "$(hadoop classpath)" -d "$PROJECT/build" "$PROJECT"/java/src/*.java "$PROJECT"/java/src/*/*.java
jar -cf "$JAR" -C "$PROJECT/build" .
echo "Built $JAR with classes:"
jar -tf "$JAR" | grep '\.class$' | sed 's/^/  /'
