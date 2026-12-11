import org.apache.calcite.rel.RelNode;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.runtime.jobgraph.IntermediateDataSet;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.tasks.JobCheckpointingSettings;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.planner.operations.PlannerQueryOperation;
import org.apache.flink.table.operations.SinkModifyOperation;
import org.apache.flink.table.operations.QueryOperation;
import org.apache.flink.table.planner.delegation.ParserImpl;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.parse.CalciteParser;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeGraph;
import org.apache.flink.types.Row;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import scala.collection.JavaConverters;

/**
 * Walks one SQL statement through every stage of the original Flink pipeline and prints the
 * intermediate artifact of each stage:
 *
 *   SQL -> AST (SqlNode) -> Operation -> RelNodes -> OptimizedRelNodes -> ExecNodeGraph
 *       -> Transformations -> StreamGraph -> JobGraph
 *
 * The stages are driven with the same planner methods that TableEnvironmentImpl uses internally;
 * nothing is submitted to a running cluster. The blackhole sink keeps the log clean.
 *
 * <p>Usage (from the project root): bash verify/run.sh
 */
public class PipelineProbe {

    static final String SRC = "sales_src";
    static StreamExecutionEnvironment ENV;

    public static void main(String[] args) throws Exception {
        // an in-process MiniCluster on a free REST port: nothing is submitted to a running cluster
        Configuration conf = new Configuration();
        conf.set(RestOptions.PORT, 0);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(2, conf);
        env.enableCheckpointing(30_000L);
        ENV = env;
        DataStream<Row> src = env.fromCollection(
                java.util.Arrays.asList(
                        row("book", "b1", 12L), row("book", "b2", 19L), row("book", "b3", 11L), row("book", "b4", 11L),
                        row("fruit", "f1", 33L), row("fruit", "f2", 44L), row("fruit", "f3", 22L)),
                Types.ROW_NAMED(new String[] {"category", "product", "sales"},
                        Types.STRING, Types.STRING, Types.LONG));
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.executeSql("CREATE TABLE bh_sink (category STRING, total BIGINT, cnt BIGINT) WITH ('connector' = 'blackhole')");
        tEnv.executeSql("CREATE TABLE bh_sink2 (category STRING, product STRING, sales BIGINT) WITH ('connector' = 'blackhole')");
        org.apache.flink.table.api.Schema schema = org.apache.flink.table.api.Schema.newBuilder()
                .column("category", "STRING").column("product", "STRING").column("sales", "BIGINT").build();
        tEnv.createTemporaryView(SRC, tEnv.fromDataStream(src, schema));

        String aggQuery = "SELECT category, SUM(sales) AS total, COUNT(*) AS cnt FROM " + SRC + " WHERE sales > 15 GROUP BY category";
        String simpleQuery = "SELECT category, product, sales FROM " + SRC + " WHERE sales > 15";

        begin("caseA");
        section("sql");
        System.out.println("-- 聚合作业：源表 -> 过滤 -> 按品类聚合 -> blackhole sink\nINSERT INTO bh_sink\n" + aggQuery);
        walk(tEnv, "INSERT INTO bh_sink\n" + aggQuery);
        section("run");
        run(tEnv, "INSERT INTO bh_sink\n" + aggQuery);
        run(tEnv, aggQuery);
        end("caseA");

        begin("caseB");
        section("sql");
        System.out.println("-- 简单作业：源表 -> 过滤 -> blackhole sink（sink writer 不能并入以 legacy source 为链头的链）\nINSERT INTO bh_sink2\n" + simpleQuery);
        walk(tEnv, "INSERT INTO bh_sink2\n" + simpleQuery);
        end("caseB");

        begin("caseC");
        section("sql");
        String explain = "EXPLAIN PLAN FOR INSERT INTO bh_sink\n" + aggQuery;
        System.out.println("-- EXPLAIN 语句本身\n" + explain);
        section("explain_executeSql");
        try {
            TableResult result = tEnv.executeSql(explain);
            System.out.println("TableResult: resolved schema " + result.getResolvedSchema().getColumnNames());
            java.util.Iterator<Row> rows = result.collect();
            int printed = 0;
            while (rows.hasNext() && printed < 3) {
                String[] lines = String.valueOf(rows.next().getField(0)).split("\n");
                System.out.println("row " + (printed + 1) + ": field result has " + lines.length
                        + " lines, first 6 shown:");
                for (int i = 0; i < Math.min(lines.length, 6); i++) {
                    System.out.println("  " + lines[i]);
                }
                printed++;
            }
        } catch (Throwable t) {
            System.out.println(t.getClass().getSimpleName() + ": " + firstLine(t.getMessage()));
        }
        section("explainSql");
        System.out.println(tEnv.explainSql("INSERT INTO bh_sink\n" + aggQuery).trim());
        end("caseC");

        error("caseD", "语法错误：FROM 子句缺失，在第 1 阶段（SQL → AST）失败",
                "SELECT category WHERE sales > 15", tEnv);
        error("caseE", "列不存在：语法正确，在第 2 阶段（校验）失败",
                "SELECT nope FROM " + SRC, tEnv);
        error("caseF", "表不存在：INSERT 的目标表没有定义，在第 2 阶段（校验）失败",
                "INSERT INTO no_such_table SELECT category FROM " + SRC, tEnv);
        begin("caseG");
        section("sql");
        System.out.println("-- 一次传入两条语句\nSELECT 1; SELECT 2");
        section("error");
        try {
            tEnv.executeSql("SELECT 1; SELECT 2");
        } catch (Throwable t) {
            System.out.println(t.getClass().getSimpleName() + ": " + firstLine(t.getMessage()));
        }
        end("caseG");
    }

    // ----------------------------------------------------------------------------------------
    // the eight stages
    // ----------------------------------------------------------------------------------------

    static void walk(StreamTableEnvironment tEnv, String sql) throws Exception {
        TableEnvironmentImpl impl = (TableEnvironmentImpl) tEnv;
        PlannerBase planner = (PlannerBase) impl.getPlanner();

        section("stage1");
        System.out.println(ast(sql, planner));

        section("stage2");
        List<Operation> operations = planner.getParser().parse(sql);
        Operation operation = operations.get(0);
        System.out.println(describeOperation(operation));

        section("stage3");
        RelNode sinkRel = planner.translateToRel((ModifyOperation) operation);
        System.out.println(sinkRel.explain());

        section("stage4");
        RelNode optimized = planner.optimize(sinkRel);
        System.out.println(optimized.explain());

        section("stage5");
        ExecNodeGraph graph = planner.translateToExecNodeGraph(
                JavaConverters.asScalaBufferConverter(Collections.singletonList(optimized)).asScala(), false);
        StringBuilder sb = new StringBuilder();
        for (ExecNode<?> root : graph.getRootNodes()) {
            describeExecNode(root, 0, sb, new java.util.IdentityHashMap<>());
        }
        System.out.println(sb.toString().trim());

        section("stage6");
        List<Transformation<?>> transformations = planner.translateToPlan(graph);
        for (Transformation<?> t : transformations) {
            java.util.IdentityHashMap<Transformation<?>, Integer> ids = new java.util.IdentityHashMap<>();
            number(t, ids);
            System.out.print(describeTransformation(t, 0, ids));
        }

        section("stage7");
        StreamGraph streamGraph = ENV.generateStreamGraph(transformations);
        System.out.println(describeStreamGraph(streamGraph));

        section("stage8");
        JobGraph jobGraph = streamGraph.getJobGraph(Thread.currentThread().getContextClassLoader(), null);
        System.out.println(describeJobGraph(jobGraph));
    }

    static void run(StreamTableEnvironment tEnv, String sql) throws Exception {
        TableResult result = tEnv.executeSql(sql);
        if (!sql.trim().toUpperCase().startsWith("INSERT")) {
            // a plain query: print the changelog rows the job returns
            java.util.Iterator<Row> it = result.collect();
            while (it.hasNext()) {
                System.out.println(it.next());
            }
            return;
        }
        // an INSERT: wait for the bounded job to finish and report its status
        // await() returns when the bounded job has finished; the in-process cluster is shut down
        // right after that, so the status must not be asked for afterwards
        result.await();
        System.out.println("await() returned: the bounded job has finished.");
    }

    // ----------------------------------------------------------------------------------------
    // stage 1: SqlNode
    // ----------------------------------------------------------------------------------------

    static CalciteParser calciteParser(PlannerBase planner) throws Exception {
        ParserImpl parser = (ParserImpl) planner.getParser();
        Field f = ParserImpl.class.getDeclaredField("calciteParserSupplier");
        f.setAccessible(true);
        @SuppressWarnings("unchecked")
        java.util.function.Supplier<CalciteParser> supplier =
                (java.util.function.Supplier<CalciteParser>) f.get(parser);
        return supplier.get();
    }

    static String ast(String sql, PlannerBase planner) throws Exception {
        SqlNodeList list = calciteParser(planner).parseSqlList(sql);
        StringBuilder sb = new StringBuilder();
        for (SqlNode node : list.getList()) {
            sb.append(String.format("%s  (%s)%n", node.getKind(), node.getClass().getSimpleName()));
            dump(node, "  ", 0, sb);
            sb.append("unparsed: ").append(node.toSqlString(c -> c).getSql()).append('\n');
        }
        return sb.toString().trim();
    }

    static void dump(SqlNode node, String indent, int depth, StringBuilder sb) {
        if (depth >= 6) {
            return;
        }
        if (node instanceof SqlCall) {
            for (SqlNode operand : ((SqlCall) node).getOperandList()) {
                if (operand == null) {
                    continue;
                }
                if (operand instanceof SqlNodeList) {
                    for (SqlNode e : ((SqlNodeList) operand).getList()) {
                        sb.append(indent).append("+- ").append(describe(e)).append('\n');
                        dump(e, indent + "   ", depth + 1, sb);
                    }
                } else {
                    sb.append(indent).append("+- ").append(describe(operand)).append('\n');
                    dump(operand, indent + "   ", depth + 1, sb);
                }
            }
        }
    }

    static String describe(SqlNode node) {
        String text = node instanceof SqlLiteral ? node.toSqlString(c -> c).getSql()
                : node instanceof SqlIdentifier ? String.join(".", ((SqlIdentifier) node).names)
                : node instanceof SqlNodeList ? "list" : "";
        if (node instanceof SqlCall) {
            text = ((SqlCall) node).getOperator().getName() + (text.isEmpty() ? "" : " " + text);
        }
        return String.format("%s %s(%s)", node.getKind(), node.getClass().getSimpleName(), text).trim();
    }

    // ----------------------------------------------------------------------------------------
    // stage 2: Operation
    // ----------------------------------------------------------------------------------------

    static String describeOperation(Operation operation) {
        StringBuilder sb = new StringBuilder();
        sb.append(operation.getClass().getSimpleName()).append('\n');
        if (operation instanceof SinkModifyOperation) {
            SinkModifyOperation sink = (SinkModifyOperation) operation;
            ObjectIdentifier id = sink.getContextResolvedTable().getIdentifier();
            sb.append("  target table: ").append(id).append('\n');
            QueryOperation child = sink.getChild();
            sb.append("  child: ").append(child.getClass().getSimpleName()).append('\n');
            if (child instanceof PlannerQueryOperation) {
                RelNode tree = ((PlannerQueryOperation) child).getCalciteTree();
                sb.append("  calciteTree (RelNode built by SqlToRelConverter during conversion):\n");
                sb.append(indent(tree.explain()));
            }
            sb.append("  resolved schema: ").append(child.getResolvedSchema().getColumnNames()).append('\n');
        }
        return sb.toString().trim();
    }

    // ----------------------------------------------------------------------------------------
    // stage 6: Transformation
    // ----------------------------------------------------------------------------------------

    static void number(Transformation<?> t, java.util.IdentityHashMap<Transformation<?>, Integer> ids) {
        if (t == null || ids.containsKey(t)) {
            return;
        }
        ids.put(t, ids.size());
        for (Transformation<?> in : t.getInputs()) {
            number(in, ids);
        }
    }

    static String describeTransformation(Transformation<?> t, int depth, java.util.IdentityHashMap<Transformation<?>, Integer> ids) {
        StringBuilder sb = new StringBuilder();
        String pad = String.join("", Collections.nCopies(depth, "    "));
        String inputs = t.getInputs().stream().map(x -> String.valueOf(ids.get(x)))
                .collect(Collectors.joining(", "));
        sb.append(pad).append(String.format("T%d %s name=%s parallelism=%d maxParallelism=%d inputs=[%s]%n",
                ids.get(t), t.getClass().getSimpleName(), t.getName(), t.getParallelism(), t.getMaxParallelism(), inputs));
        for (Transformation<?> in : t.getInputs()) {
            if (depth == 0 || ids.get(in) > ids.get(t)) {
                sb.append(describeTransformation(in, depth + 1, ids));
            }
        }
        return sb.toString();
    }

    // ----------------------------------------------------------------------------------------
    // stage 7: StreamGraph
    // ----------------------------------------------------------------------------------------

    /** Every node of the graph: all vertex IDs returned by getVertexIDs(), ordered by id. */
    static List<StreamNode> streamNodes(StreamGraph g) throws Exception {
        // getVertexIDs() is protected; the public getSinkIDs() only knows legacy sinks
        java.lang.reflect.Method m = StreamGraph.class.getDeclaredMethod("getVertexIDs");
        m.setAccessible(true);
        java.util.TreeSet<Integer> ids = new java.util.TreeSet<>((java.util.Collection<Integer>) m.invoke(g));
        List<StreamNode> nodes = new ArrayList<>();
        for (Integer id : ids) {
            nodes.add(g.getStreamNode(id));
        }
        return nodes;
    }

    static void describeExecNode(ExecNode<?> node, int depth, StringBuilder sb,
            java.util.IdentityHashMap<ExecNode<?>, Boolean> seen) {
        String pad = String.join("", Collections.nCopies(depth * 2, "  "));
        sb.append(pad).append(node.getClass().getSimpleName()).append("  ")
                .append(node.getDescription().replace('\n', ' ')).append('\n');
        if (seen.put(node, true) == null) {
            for (org.apache.flink.table.planner.plan.nodes.exec.ExecEdge e : node.getInputEdges()) {
                describeExecNode(e.getSource(), depth + 1, sb, seen);
            }
        }
    }

    static String describeStreamGraph(StreamGraph g) throws Exception {
        StringBuilder sb = new StringBuilder();
        List<StreamNode> nodes = streamNodes(g);
        for (StreamNode n : nodes) {
            StreamOperatorFactory<?> factory = n.getOperatorFactory();
            sb.append(String.format("node %d  parallelism=%d  %s  factory=%s  chainingStrategy=%s%n",
                    n.getId(), n.getParallelism(), n.getOperatorName(),
                    factory == null ? "virtual (no operator)" : factory.getClass().getSimpleName(),
                    factory == null ? "-" : factory.getChainingStrategy()));
        }
        sb.append("-- edges\n");
        for (StreamNode n : nodes) {
            for (StreamEdge e : n.getOutEdges()) {
                sb.append(String.format("%d -> %d  partitioner=%s  exchangeMode=%s%n",
                        e.getSourceId(), e.getTargetId(),
                        e.getPartitioner() == null ? "null" : e.getPartitioner().getClass().getSimpleName(),
                        e.getExchangeMode()));
            }
        }
        return sb.toString().trim();
    }

    // ----------------------------------------------------------------------------------------
    // stage 8: JobGraph
    // ----------------------------------------------------------------------------------------

    static String describeJobGraph(JobGraph jobGraph) throws Exception {
        StringBuilder sb = new StringBuilder();
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        JobCheckpointingSettings ck = jobGraph.getCheckpointingSettings();
        sb.append(String.format("vertices=%d  checkpointInterval=%d ms  checkpointMode=%s%n",
                jobGraph.getNumberOfVertices(),
                ck.getCheckpointCoordinatorConfiguration().getCheckpointInterval(),
                ck.getCheckpointCoordinatorConfiguration().isExactlyOnce() ? "EXACTLY_ONCE" : "AT_LEAST_ONCE"));
        Map<String, String> producers = new HashMap<>();
        for (JobVertex v : jobGraph.getVertices()) {
            for (IntermediateDataSet ds : v.getProducedDataSets()) {
                producers.put(ds.getId().toString(), v.getName() + " [" + shortId(v.getID().toString()) + "]");
            }
        }
        for (JobVertex v : jobGraph.getVertices()) {
            sb.append(String.format("JobVertex [%s] \"%s\"  parallelism=%d  slotSharingGroup=%s%n",
                    shortId(v.getID().toString()), v.getName(), v.getParallelism(),
                    v.getSlotSharingGroup().getSlotSharingGroupId()));
            for (org.apache.flink.runtime.jobgraph.JobEdge e : v.getInputs()) {
                sb.append(String.format("    input <- %s  distribution=%s%n",
                        producers.get(e.getSourceId().toString()), e.getDistributionPattern()));
            }
            StreamConfig head = new StreamConfig(v.getConfiguration());
            sb.append(String.format("    chain: head=%s (chainIndex=%d, chainStart=%s, chainEnd=%s) factory=%s%n",
                    head.getOperatorName(), head.getChainIndex(), head.isChainStart(), head.isChainEnd(),
                    head.getStreamOperatorFactory(cl) == null ? "?" : head.getStreamOperatorFactory(cl).getClass().getSimpleName()));
            List<Integer> order = new ArrayList<>(head.getTransitiveChainedTaskConfigs(cl).keySet());
            Collections.sort(order);
            for (Integer id : order) {
                StreamConfig c = head.getTransitiveChainedTaskConfigs(cl).get(id);
                sb.append(String.format("           chained: %s (chainIndex=%d) factory=%s%n", c.getOperatorName(), c.getChainIndex(),
                        c.getStreamOperatorFactory(cl) == null ? "?" : c.getStreamOperatorFactory(cl).getClass().getSimpleName()));
            }
        }
        return sb.toString().trim();
    }

    static String shortId(String id) {
        return id.length() > 8 ? id.substring(0, 8) : id;
    }

    // ----------------------------------------------------------------------------------------
    // helpers
    // ----------------------------------------------------------------------------------------

    static Row row(String c, String p, long s) {
        return Row.of(c, p, s);
    }

    static String indent(String text) {
        StringBuilder sb = new StringBuilder();
        for (String line : text.split("\n")) {
            sb.append("    ").append(line).append('\n');
        }
        return sb.toString();
    }

    static String firstLine(String s) {
        return s == null ? "" : s.split("\n")[0];
    }

    static void error(String name, String title, String sql, StreamTableEnvironment tEnv) {
        begin(name);
        section("sql");
        System.out.println("-- " + title + "\n" + sql);
        section("error");
        try {
            tEnv.executeSql(sql);
            System.out.println("(no exception)");
        } catch (Throwable t) {
            Throwable root = t;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            System.out.println(t.getClass().getSimpleName() + ": " + firstLine(t.getMessage()));
            System.out.println("root cause: " + root.getClass().getSimpleName() + ": " + firstLine(root.getMessage()));
        }
        end(name);
    }

    static void begin(String name) {
        System.out.println("#### BEGIN " + name);
    }

    static void end(String name) {
        System.out.println("#### END " + name);
    }

    static void section(String name) {
        System.out.println("---- " + name);
    }
}
