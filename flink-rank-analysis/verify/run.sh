#!/usr/bin/env bash
# Fixed inputs of three sources live in data/*.csv (sales_src, clicks_src, orders_src); the rows
# of sales_evict_src, timed_src and limits_src are only embedded in RankDemo.java.
# Step 1 (RankDemo): run the SQL cases against a NATIVE Flink 1.19 distribution (in-process
# MiniCluster, parallelism 1). It does not submit anything to a cluster that is already running.
# Step 2 (StateProbe): feed the walkthrough inputs to the original rank function classes and
# record their internal state after every row.
# Step 3: run the Python port of the functions and compare it with both recordings.
#
# Usage: FLINK_HOME=/path/to/flink-1.19.2 bash verify/run.sh
set -euo pipefail
cd "$(dirname "$0")/.."
FLINK_HOME="${FLINK_HOME:?set FLINK_HOME to a native Flink 1.19 installation}"
CP="$FLINK_HOME/lib/*"
mkdir -p verify/out demo-out
javac -cp "$CP" -d verify/out verify/RankDemo.java verify/StateProbe.java
env -u FLINK_CONF_DIR -u FLINK_HOME java -Xmx2g \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
  --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.net=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED \
  --add-opens=java.base/sun.net.util=ALL-UNNAMED \
  -cp "verify/out:$CP" RankDemo demo-out > demo-out/demo-output.txt 2> demo-out/demo-stderr.log
rm -f demo-out/demo-stderr.log
echo "== walkthrough vs the original function classes (internal state after every row)"
env -u FLINK_CONF_DIR -u FLINK_HOME java -cp "verify/out:$CP" StateProbe > demo-out/state-probe.json
python3 tools/check_state_probe.py | tail -n 1
echo "== Python port vs the unit tests and the real job output"
python3 tools/simulate.py --json | tail -n 2
echo "demo output: demo-out/demo-output.txt"
