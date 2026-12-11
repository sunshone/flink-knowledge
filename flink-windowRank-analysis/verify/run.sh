#!/usr/bin/env bash
# Runs the SQL cases of this micro-project against a NATIVE Flink 1.19 distribution and checks the
# walkthrough data of the interactive stepper against three baselines.
#
# Step 1 (WindowRankDemo):  run every sql/*.sql case in an in-process MiniCluster (parallelism 1,
#                           REST port 0). Nothing is submitted to a cluster that is already running.
# Step 2 (WindowRankProbe): feed the walkthrough inputs (data/walkthrough-inputs.txt) to the ORIGINAL
#                           WindowRankProcessor of flink-table-runtime and record its internal state
#                           after every step (demo-out/state-probe.json).
# Step 3 (simulate.py):     run the Python port of the runtime classes and compare it with the unit
#                           tests of Flink, the job output of step 1 and the recording of step 2.
#                           The comparison is saved in demo-out/walkthrough-check.txt.
#
# Usage: FLINK_HOME=/path/to/flink-1.19.2 bash verify/run.sh
set -euo pipefail
cd "$(dirname "$0")/.."
FLINK_HOME="${FLINK_HOME:-/opt/flink}"
# the jars of a GFV installation (gluten, velox4j, nexmark, arrow) are left out on purpose
CP=""
for j in "$FLINK_HOME"/lib/*.jar; do
  case "$(basename "$j")" in
    gluten-*|velox4j-*|nexmark-*|arrow-*|flatbuffers-*) ;;
    *) CP="${CP:+$CP:}$j" ;;
  esac
done
ADDS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED
--add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED
--add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED
--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/sun.net.util=ALL-UNNAMED"
mkdir -p verify/out demo-out
javac -cp "$CP" -d verify/out verify/WindowRankDemo.java verify/WindowRankProbe.java

echo "== 1. SQL cases on a native Flink (in-process MiniCluster, parallelism 1)"
env -u FLINK_CONF_DIR -u FLINK_HOME java -Xmx2g $ADDS -cp "verify/out:$CP" WindowRankDemo \
  > demo-out/demo-output.txt 2> demo-out/demo-stderr.log
rm -f demo-out/demo-stderr.log
echo "   $(grep -c '^#### BEGIN' demo-out/demo-output.txt) cases -> demo-out/demo-output.txt"

echo "== 2. the original WindowRankProcessor, internal state after every step"
env -u FLINK_CONF_DIR -u FLINK_HOME java -cp "verify/out:$CP" $ADDS WindowRankProbe \
  > demo-out/state-probe.json
echo "   $(grep -c '"in"' demo-out/state-probe.json) steps -> demo-out/state-probe.json"

echo "== 3. Python port vs unit tests, job output and the original class"
python3 tools/simulate.py > demo-out/walkthrough-check.txt
tail -n 2 demo-out/walkthrough-check.txt
