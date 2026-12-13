#!/usr/bin/env bash
# Compiles and runs OptimizeProbe against a NATIVE Flink 1.19 distribution (in-process MiniCluster,
# parallelism 2, REST port 0). The probe only plans queries; it does not submit anything to a
# cluster that is already running.
#
# Usage: FLINK_HOME=/path/to/flink-1.19.2 bash verify/run.sh
set -euo pipefail
cd "$(dirname "$0")/.."
FLINK_HOME="${FLINK_HOME:-/opt/flink-1.19.2}"
# The probe calls planner classes directly, so the planner jar replaces the loader jar that
# would hide the planner behind its own class loader. Gluten jars deployed into lib/ shadow the
# native planner classes, so they are left out.
PLANNER_JAR="$(ls "$FLINK_HOME"/opt/flink-table-planner_2.12-*.jar)"
CP="$(ls "$FLINK_HOME"/lib/*.jar | grep -v 'flink-table-planner-loader' | grep -v '/gluten-' | tr '\n' ':')$PLANNER_JAR"
mkdir -p demo-out
rm -f demo-out/javac.log demo-out/probe-stderr.log
rm -rf verify/out && mkdir -p verify/out
# the build directory is removed when the script exits, whether the run succeeds or not
trap 'rm -rf verify/out' EXIT
if ! javac -nowarn -cp "$CP" -d verify/out verify/OptimizeProbe.java 2> demo-out/javac.log; then
  grep -E "error:|warning:" -A 3 demo-out/javac.log | head -60 || true
  echo "compilation failed, see demo-out/javac.log" >&2
  exit 1
fi
rm -f demo-out/javac.log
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
  -cp "verify/out:$CP" OptimizeProbe > demo-out/demo-output.txt 2> demo-out/probe-stderr.log
if grep -c "^---- error$" demo-out/demo-output.txt > /dev/null; then
  echo "some cases reported an error, see the 'error' sections in demo-out/demo-output.txt" >&2
  head -c 4000 demo-out/probe-stderr.log >&2 || true
else
  echo "stderr lines: $(wc -l < demo-out/probe-stderr.log)"
fi
rm -f demo-out/probe-stderr.log
echo "probe output: demo-out/demo-output.txt ($(wc -l < demo-out/demo-output.txt) lines)"
