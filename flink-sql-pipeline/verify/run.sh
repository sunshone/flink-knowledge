#!/usr/bin/env bash
# Compiles and runs PipelineProbe against a NATIVE Flink 1.19 distribution (in-process MiniCluster,
# parallelism 2). It does not submit anything to a cluster that is already running.
#
# Usage: FLINK_HOME=/path/to/flink-1.19.2 bash verify/run.sh
set -euo pipefail
cd "$(dirname "$0")/.."
FLINK_HOME="${FLINK_HOME:?set FLINK_HOME to a native Flink 1.19 installation}"
# The probe calls planner classes directly, so the planner jar replaces the loader jar that
# would hide the planner behind its own class loader. Gluten jars deployed into lib/ shadow the
# native planner classes, so they are left out.
PLANNER_JAR="$(ls "$FLINK_HOME"/opt/flink-table-planner_2.12-*.jar)"
CP="$(ls "$FLINK_HOME"/lib/*.jar | grep -v 'flink-table-planner-loader' | grep -v '/gluten-' | tr '\n' ':')$PLANNER_JAR"
mkdir -p verify/out demo-out
rm -f demo-out/javac.log demo-out/probe-stderr.log
rm -rf verify/out && mkdir -p verify/out
if ! javac -nowarn -cp "$CP" -d verify/out verify/PipelineProbe.java 2> demo-out/javac.log; then
  grep "error:" -A 3 demo-out/javac.log || true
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
  -cp "verify/out:$CP" PipelineProbe > demo-out/demo-output.txt 2> demo-out/probe-stderr.log
rm -f demo-out/probe-stderr.log
echo "probe output: demo-out/demo-output.txt"
