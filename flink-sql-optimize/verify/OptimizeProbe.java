import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelTrait;
import org.apache.calcite.plan.hep.HepMatchOrder;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.Expressions;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.config.OptimizerConfigOptions;
import org.apache.flink.table.api.internal.StatementSetImpl;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.CatalogManager;
import org.apache.flink.table.catalog.FunctionCatalog;
import org.apache.flink.table.module.ModuleManager;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.planner.calcite.FlinkContext;
import org.apache.flink.table.planner.calcite.FlinkRelBuilder;
import org.apache.flink.table.planner.calcite.RexFactory;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.optimize.RelNodeBlock;
import org.apache.flink.table.planner.plan.optimize.program.FlinkChainedProgram;
import org.apache.flink.table.planner.plan.optimize.program.FlinkHepRuleSetProgramBuilder;
import org.apache.flink.table.planner.plan.optimize.program.FlinkGroupProgram;
import org.apache.flink.table.planner.plan.optimize.program.FlinkHepRuleSetProgram;
import org.apache.flink.table.planner.plan.optimize.program.FlinkOptimizeProgram;
import org.apache.flink.table.planner.plan.optimize.program.FlinkRuleSetProgram;
import org.apache.flink.table.planner.plan.optimize.program.FlinkVolcanoProgram;
import org.apache.flink.table.planner.plan.optimize.program.StreamOptimizeContext;
import org.apache.flink.table.planner.plan.trait.MiniBatchInterval;
import org.apache.flink.table.planner.plan.trait.MiniBatchMode;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import scala.Option;
import scala.Tuple2;
import scala.collection.JavaConverters;

/**
 * Drives the ORIGINAL Flink SQL planner (no Gluten) and prints, per case, the evidence of the
 * logical and the physical optimization phase:
 *
 *   SQL -> unoptimized plan (RelNode tree with a LogicalSink root) -> plan after every program
 *   (group) of FlinkStreamProgram -> optimized physical plan
 *
 * The "groups" section replays the program chain of the planner itself: the probe builds the chain
 * with FlinkStreamProgram.buildProgram(tableConfig) and then calls optimize(root, context) of the
 * programs one after another, in chain order (inside a group: every sub-program, repeated
 * `iterations` times), which is exactly what FlinkChainedProgram.optimize and
 * FlinkGroupProgram.optimize do. The context carries the same values that
 * StreamCommonSubGraphBasedOptimizer.optimizeTree passes for a plan with a single sink block.
 * The "replay_check" section compares the plan at the end of the replay with the plan that
 * PlannerBase.optimize returns for the same query. The "rules" section applies every rule of the
 * Hep rule-set programs named for the case alone to the plan in front of that program and lists
 * the rules that change the plan.
 *
 * Nothing is submitted to a running cluster: the in-process MiniCluster (parallelism 2, REST port
 * 0) is only used to create the TableEnvironment; no job is executed.
 *
 * <p>Usage (from the project root): bash verify/run.sh
 */
public class OptimizeProbe {

    static final String SRC = "sales_src";
    static final String DIM = "dim_src";
    static StreamTableEnvironment TENV;
    static PlannerBase PLANNER;

    public static void main(String[] args) throws Exception {
        // an in-process MiniCluster on a free REST port: nothing is submitted to a running cluster
        Configuration conf = new Configuration();
        conf.set(RestOptions.PORT, 0);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(2, conf);
        TENV = StreamTableEnvironment.create(env);
        PLANNER = (PlannerBase) ((TableEnvironmentImpl) TENV).getPlanner();

        TENV.executeSql("CREATE TABLE " + SRC + " (category STRING, product STRING, sales BIGINT)"
                + " WITH ('connector' = 'datagen', 'rows-per-second' = '1')");
        TENV.executeSql("CREATE TABLE " + DIM + " (product STRING, price BIGINT)"
                + " WITH ('connector' = 'datagen', 'rows-per-second' = '1')");
        TENV.executeSql("CREATE TABLE big_src (a BIGINT, b BIGINT, c BIGINT)"
                + " WITH ('connector' = 'datagen', 'rows-per-second' = '1')");
        TENV.executeSql("CREATE TABLE mid_src (d BIGINT, e BIGINT)"
                + " WITH ('connector' = 'datagen', 'rows-per-second' = '1')");
        TENV.executeSql("CREATE TABLE small_src (f BIGINT, g BIGINT, h BIGINT)"
                + " WITH ('connector' = 'datagen', 'rows-per-second' = '1')");
        TENV.executeSql("CREATE TABLE bh_agg (category STRING, total BIGINT, cnt BIGINT) WITH ('connector' = 'blackhole')");
        TENV.executeSql("CREATE TABLE bh_join (category STRING, product STRING, sales BIGINT, price BIGINT) WITH ('connector' = 'blackhole')");
        TENV.executeSql("CREATE TABLE bh_sub (category STRING, product STRING, sales BIGINT) WITH ('connector' = 'blackhole')");
        TENV.executeSql("CREATE TABLE bh_simple (category STRING, sales BIGINT) WITH ('connector' = 'blackhole')");
        TENV.executeSql("CREATE TABLE bh_rank (category STRING, product STRING, sales BIGINT, rownum BIGINT) WITH ('connector' = 'blackhole')");
        TENV.executeSql("CREATE TABLE bh_reorder (a BIGINT, b BIGINT, c BIGINT, d BIGINT, e BIGINT, f BIGINT, g BIGINT) WITH ('connector' = 'blackhole')");
        TENV.executeSql("CREATE TABLE bh_wm (category STRING, wstart TIMESTAMP(3), total BIGINT) WITH ('connector' = 'blackhole')");

        String[] names = {"case_filter_agg", "case_project", "case_filter_join", "case_subquery", "case_rank",
                "case_minibatch", "case_join_reorder_off", "case_join_reorder_on", "case_blocks",
                "case_watermark_transpose"};
        for (String name : names) {
            try {
                resetConfig();
                if (name.equals("case_filter_agg")) caseFilterAgg();
                else if (name.equals("case_project")) caseProject();
                else if (name.equals("case_filter_join")) caseFilterJoin();
                else if (name.equals("case_subquery")) caseSubQuery();
                else if (name.equals("case_rank")) caseRank();
                else if (name.equals("case_minibatch")) caseMiniBatch();
                else if (name.equals("case_join_reorder_off")) caseJoinReorder(false);
                else if (name.equals("case_join_reorder_on")) caseJoinReorder(true);
                else if (name.equals("case_blocks")) caseBlocks(env);
                else if (name.equals("case_watermark_transpose")) caseWatermarkTranspose(env);
            } catch (Throwable t) {
                System.out.println("#### BEGIN " + name);
                System.out.println("---- error");
                System.out.println(t.getClass().getSimpleName() + ": " + t.getMessage());
                Throwable cause = t;
                while (cause.getCause() != null && cause.getCause() != cause) {
                    cause = cause.getCause();
                }
                System.out.println("root cause: " + cause.getClass().getName() + ": " + cause.getMessage());
                for (StackTraceElement e : cause.getStackTrace()) {
                    if (e.getClassName().startsWith("org.apache.flink.table.planner.plan")) {
                        System.out.println("  at " + e);
                    }
                }
                System.out.println("#### END " + name);
            }
        }
    }

    static void resetConfig() {
        TENV.getConfig().set(OptimizerConfigOptions.TABLE_OPTIMIZER_JOIN_REORDER_ENABLED, false);
        TENV.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED, false);
    }

    // ----------------------------------------------------------------------------------------
    // cases: what a program group changes in the plan
    // ----------------------------------------------------------------------------------------

    static void caseFilterAgg() throws Exception {
        String sql = "INSERT INTO bh_agg\n"
                + "SELECT category, SUM(sales) AS total, COUNT(*) AS cnt FROM " + SRC + "\n"
                + "GROUP BY category\n"
                + "HAVING category = 'book' AND SUM(sales) > 20";
        begin("case_filter_agg");
        section("sql");
        System.out.println("-- 聚合之上的 HAVING 条件被拆开：只引用分组键的谓词下推到聚合之下，引用聚合结果的谓词留在聚合之上\n"
                + sql);
        common(sql, true);
        rules(sql, "3;4.0.0;4.0.1;5");
        end("case_filter_agg");
    }

    static void caseProject() throws Exception {
        String sql = "INSERT INTO bh_simple\n"
                + "SELECT category, sales FROM (\n"
                + "  SELECT category, product, sales, sales * 2 AS double_sales FROM " + SRC + ") t\n"
                + "WHERE category = 'book'";
        begin("case_project");
        section("sql");
        System.out.println("-- 投影改写：上层的投影只保留两列，下层的投影没有被用到的列不再计算，过滤与投影合并为一个 Calc\n"
                + sql);
        common(sql, true);
        rules(sql, "3;4.0.1;5");
        end("case_project");
    }

    static void caseFilterJoin() throws Exception {
        String sql = "INSERT INTO bh_join\n"
                + "SELECT l.category, r.product, l.sales, r.price\n"
                + "FROM " + SRC + " l JOIN " + DIM + " r ON l.product = r.product\n"
                + "WHERE l.category = 'book' AND r.price > 10";
        begin("case_filter_join");
        section("sql");
        System.out.println("-- 连接之上的过滤条件被推入连接的两个输入，投影只把连接用到的列留给连接\n" + sql);
        common(sql, true);
        rules(sql, "3;4.0.1;5");
        end("case_filter_join");
    }

    static void caseSubQuery() throws Exception {
        String sql = "INSERT INTO bh_sub\n"
                + "SELECT category, product, sales FROM " + SRC + "\n"
                + "WHERE product IN (SELECT product FROM " + DIM + " WHERE price > 10)";
        begin("case_subquery");
        section("sql");
        System.out.println("-- IN 子查询：过滤条件里的子查询先被改写成 semi join，随后去掉子查询节点\n" + sql);
        common(sql, true);
        rules(sql, "0.1;0.2;5");
        end("case_subquery");
    }

    static void caseRank() throws Exception {
        String sql = "INSERT INTO bh_rank\n"
                + "SELECT category, product, sales, rownum FROM (\n"
                + "  SELECT category, product, sales,\n"
                + "         ROW_NUMBER() OVER (PARTITION BY category ORDER BY sales DESC) AS rownum\n"
                + "  FROM " + SRC + ") t\n"
                + "WHERE rownum <= 2";
        begin("case_rank");
        section("sql");
        System.out.println("-- 窗口排名：OVER 窗口加上对名次的过滤被识别为 Top-N，改写成 Rank 节点\n" + sql);
        common(sql, true);
        rules(sql, "3;5;7.0");
        section("optimized_changelog");
        System.out.println("-- explainSql(sql, CHANGELOG_MODE)：Rank 节点选定了处理策略，changelogMode 由推断得出\n"
                + sectionOf(TENV.explainSql(sql, ExplainDetail.CHANGELOG_MODE),
                        "Optimized Physical Plan"));
        end("case_rank");
    }

    static void caseMiniBatch() throws Exception {
        String sql = "INSERT INTO bh_agg\n"
                + "SELECT category, SUM(sales) AS total, COUNT(*) AS cnt FROM " + SRC + " GROUP BY category";
        TENV.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED, true);
        TENV.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ALLOW_LATENCY, Duration.ofSeconds(5));
        TENV.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_SIZE, 5000L);
        begin("case_minibatch");
        section("sql");
        System.out.println("-- 开启 mini-batch（table.exec.mini-batch.enabled=true，allow-latency=5s，size=5000）的聚合："
                + "计划中出现 MiniBatchAssigner，聚合被改写成 Local 与 Global 两阶段\n" + sql);
        common(sql, true);
        rules(sql, "10.3;10.4");
        section("optimized_changelog");
        System.out.println("-- explainSql(sql, CHANGELOG_MODE)：每个节点的 changelogMode\n"
                + sectionOf(TENV.explainSql(sql, ExplainDetail.CHANGELOG_MODE),
                        "Optimized Physical Plan"));
        end("case_minibatch");
    }

    static void caseJoinReorder(boolean reorder) throws Exception {
        String sql = "INSERT INTO bh_reorder\n"
                + "SELECT a, b, c, d, e, f, g\n"
                + "FROM big_src\n"
                + "  JOIN mid_src ON b = d\n"
                + "  JOIN small_src ON e = f\n"
                + "WHERE c > 100 AND d > 10 AND e > 10 AND f > 10 AND g > 10";
        TENV.getConfig().set(OptimizerConfigOptions.TABLE_OPTIMIZER_JOIN_REORDER_ENABLED, reorder);
        String name = reorder ? "case_join_reorder_on" : "case_join_reorder_off";
        begin(name);
        section("sql");
        System.out.println("-- 同一条三表连接查询，table.optimizer.join-reorder-enabled = " + reorder
                + "（SQL 里 big_src 上有 1 个谓词，mid_src 与 small_src 上各有 2 个；"
                + "谓词改写还会由 d > 10 与 b = d 推导出 b > 10）\n" + sql);
        common(sql, true);
        rules(sql, reorder ? "4.0.0;5.0;5.1" : "4.0.0");
        section("program_chain");
        System.out.println("-- 程序链的组成：FlinkStreamProgram.buildProgram(tableConfig) 在当前配置下生成的程序组\n"
                + describeChain());
        end(name);
    }

    static void caseBlocks(StreamExecutionEnvironment env) throws Exception {
        begin("case_blocks");
        section("sql");
        System.out.println("-- 一次翻译两个写入语句（StatementSet），两个 sink 共用同一个 Table 对象 base：");
        System.out.println("base = sales_src 中 sales > 10 的行");
        System.out.println("INSERT INTO bh_sub    SELECT category, product, sales FROM base WHERE category = 'book'");
        System.out.println("INSERT INTO bh_simple SELECT category, sales         FROM base WHERE sales < 50");
        StatementSet set = TENV.createStatementSet();
        Table base = TENV.from(SRC).filter(Expressions.$("sales").isGreater(10));
        set.addInsert("bh_sub", base.filter(Expressions.$("category").isEqual("book"))
                .select(Expressions.$("category"), Expressions.$("product"), Expressions.$("sales")));
        set.addInsert("bh_simple", base.filter(Expressions.$("sales").isLess(50))
                .select(Expressions.$("category"), Expressions.$("sales")));
        List<RelNode> roots = new ArrayList<>();
        for (ModifyOperation op : ((StatementSetImpl<?>) set).getOperations()) {
            roots.add(PLANNER.translateToRel(op));
        }
        scala.collection.Seq<RelNode> seq = JavaConverters.asScalaBufferConverter(roots).asScala();

        section("roots");
        System.out.println("-- 优化前的两个根（带 RelNode 编号）");
        for (RelNode root : roots) {
            System.out.println(treeWithIds(root));
        }
        section("blocks");
        System.out.println("-- RelNodeBlockPlanBuilder.buildRelNodeBlockPlan(roots, tableConfig) 在默认配置下切出的块"
                + "（table.optimizer.reuse-optimize-block-with-digest-enabled=false）");
        describeBlocks(seq);
        TENV.getConfig().set(
                org.apache.flink.table.planner.plan.optimize.RelNodeBlockPlanBuilder$.MODULE$
                        .TABLE_OPTIMIZER_REUSE_OPTIMIZE_BLOCK_WITH_DIGEST_ENABLED(),
                true);
        section("blocks_digest");
        System.out.println("-- 同一对根，在 table.optimizer.reuse-optimize-block-with-digest-enabled=true 时切出的块"
                + "（优化器先用 digest 合并重复的子计划，再找断点）");
        describeBlocks(seq);
        TENV.getConfig().set(
                org.apache.flink.table.planner.plan.optimize.RelNodeBlockPlanBuilder$.MODULE$
                        .TABLE_OPTIMIZER_REUSE_OPTIMIZE_BLOCK_WITH_DIGEST_ENABLED(),
                false);

        section("optimized");
        System.out.println("-- PlannerBase.optimize(roots) 的结果：两个根，带 RelNode 编号");
        scala.collection.Seq<RelNode> optimized = PLANNER.optimize(seq);
        List<RelNode> optimizedList = new ArrayList<>(
                scala.collection.JavaConverters.seqAsJavaListConverter(optimized).asJava());
        for (RelNode root : optimizedList) {
            System.out.println(treeWithIds(root));
        }
        section("shared_nodes");
        System.out.println(describeSharing(optimizedList));

        // the same two roots, optimized with digest-based block reuse switched on: the shared
        // part becomes a child block that is optimized once
        TENV.getConfig().set(
                org.apache.flink.table.planner.plan.optimize.RelNodeBlockPlanBuilder$.MODULE$
                        .TABLE_OPTIMIZER_REUSE_OPTIMIZE_BLOCK_WITH_DIGEST_ENABLED(),
                true);
        section("optimized_digest");
        System.out.println("-- 同一对根，在 table.optimizer.reuse-optimize-block-with-digest-enabled=true 时调用 PlannerBase.optimize(roots) 的结果");
        List<RelNode> optimizedWithDigest = new ArrayList<>(
                scala.collection.JavaConverters.seqAsJavaListConverter(PLANNER.optimize(seq)).asJava());
        for (RelNode root : optimizedWithDigest) {
            System.out.println(treeWithIds(root));
        }
        System.out.println(describeSharing(optimizedWithDigest));
        System.out.println("-- 两种配置下的最终计划是否相同（按 digest 比较）: "
                + plansEqual(optimizedList, optimizedWithDigest));
        TENV.getConfig().set(
                org.apache.flink.table.planner.plan.optimize.RelNodeBlockPlanBuilder$.MODULE$
                        .TABLE_OPTIMIZER_REUSE_OPTIMIZE_BLOCK_WITH_DIGEST_ENABLED(),
                false);
        end("case_blocks");
    }

    static void caseWatermarkTranspose(StreamExecutionEnvironment env) throws Exception {
        // a changelog stream (insert / update) that carries a rowtime: the window aggregate on top
        // of it needs insert-only input, so a ChangelogNormalize node is inserted
        DataStream<Row> rows = env.fromCollection(
                Arrays.asList(
                        Row.ofKind(RowKind.INSERT, "book", "b1", 12L),
                        Row.ofKind(RowKind.UPDATE_BEFORE, "book", "b1", 12L),
                        Row.ofKind(RowKind.UPDATE_AFTER, "book", "b1", 19L)),
                Types.ROW_NAMED(new String[] {"category", "product", "sales"}, Types.STRING, Types.STRING, Types.LONG));
        DataStream<Row> timed = rows.assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                        .withTimestampAssigner((record, ts) -> 0L));
        Schema schema = Schema.newBuilder()
                .column("category", "STRING NOT NULL").column("product", "STRING NOT NULL")
                .column("sales", "BIGINT")
                .columnByMetadata("rt", "TIMESTAMP_LTZ(3)", "rowtime", true)
                .watermark("rt", "rt - INTERVAL '5' SECOND")
                .primaryKey("category", "product").build();
        // an upsert stream (no UPDATE_BEFORE): an operator that needs UPDATE_BEFORE gets a
        // ChangelogNormalize node in front of it during changelog mode inference
        TENV.createTemporaryView("cdc_src",
                TENV.fromChangelogStream(timed, schema, org.apache.flink.table.connector.ChangelogMode.upsert()));
        String sql = "INSERT INTO bh_wm\n"
                + "SELECT category, TUMBLE_START(rt, INTERVAL '10' SECOND) AS wstart, SUM(sales) AS total\n"
                + "FROM cdc_src\n"
                + "GROUP BY category, TUMBLE(rt, INTERVAL '10' SECOND)";
        begin("case_watermark_transpose");
        section("sql");
        System.out.println("-- 输入是 upsert changelog 流（只有 INSERT / UPDATE_AFTER / DELETE，主键为 category, product；"
                + "rt 为 rowtime，水位线延迟 5 秒）：分组窗口聚合的输入含更新时要求输入带 UPDATE_BEFORE，"
                + "而源只产生 UPDATE_AFTER，于是计划中出现 ChangelogNormalize；物理改写阶段把 WatermarkAssigner 移到 ChangelogNormalize 与 Exchange 下面\n"
                + sql);
        common(sql, true);
        rules(sql, "10.0");
        section("optimized_changelog");
        System.out.println("-- explainSql(sql, CHANGELOG_MODE)\n"
                + sectionOf(TENV.explainSql(sql, ExplainDetail.CHANGELOG_MODE),
                        "Optimized Physical Plan"));
        end("case_watermark_transpose");
    }

    // ----------------------------------------------------------------------------------------
    // shared driver: unoptimized plan, optimized plan, replay of the program chain
    // ----------------------------------------------------------------------------------------

    static void common(String sql, boolean replay) throws Exception {
        String explain = TENV.explainSql(sql);
        section("ast");
        System.out.println("-- TableEnvironment.explainSql(sql) 的 == Abstract Syntax Tree == 一节："
                + "优化前的逻辑计划，以 LogicalSink 为根\n" + sectionOf(explain, "Abstract Syntax Tree"));
        section("optimized");
        System.out.println("-- TableEnvironment.explainSql(sql) 的 == Optimized Physical Plan == 一节：优化后的物理计划"
                + "（打印时省略了节点名里的 StreamPhysical 前缀）\n" + sectionOf(explain, "Optimized Physical Plan"));
        section("optimized_rel");
        System.out.println("-- PlannerBase.optimize(root) 返回的 RelNode 树（RelNode.explain()，节点名是完整的类名）\n"
                + PLANNER.optimize(rootOf(sql)).explain().trim());
        if (!replay) {
            return;
        }
        section("groups");
        System.out.println("-- 回放方式：用 FlinkStreamProgram.buildProgram(tableConfig) 生成程序链，"
                + "按链中顺序逐个调用程序的 optimize(root, context)（程序组内的子程序逐个调用，并按组重复 iterations 次），"
                + "每一步之后打印计划；只打印计划发生变化的那一步（节点属性、changelog 特征、行类型任一不同即算变化）\n"
                + "-- 打印格式与 EXPLAIN 相同：物理节点名省略 StreamPhysical 前缀，带 changelog 特征的节点附有 changelogMode\n"
                + "-- context 与 StreamCommonSubGraphBasedOptimizer.optimizeTree 为单个 sink 块创建的 context 取值相同"
                + "（updateBeforeRequired=false，needFinalTimeIndicatorConversion=true）");
        RelNode root = rootOf(sql);
        RelNode replayed = replay(root, PLANNER.getTableConfig());
        section("replay_check");
        RelNode real = PLANNER.optimize(rootOf(sql));
        boolean same = real.explain().equals(replayed.explain());
        System.out.println("replay 的最终计划与 PlannerBase.optimize(root) 的结果一致: " + same);
        if (!same) {
            System.out.println("-- PlannerBase.optimize(root):\n" + real.explain());
            System.out.println("-- replay:\n" + replayed.explain());
        }
    }

    /**
     * For every Hep rule-set program addressed by a path in `paths` (for example "4.0.1": top-level
     * group 4, then its sub-program 0, then that group's sub-program 1), applies each rule of the
     * program alone to the plan in front of that program and prints the rules that change the plan.
     * The plan in front of the program is rebuilt for every rule, so that no rule sees the output
     * of another one.
     */
    static void rules(String sql, String paths) throws Exception {
        section("rules");
        System.out.println("-- 规则归因：对指定的 Hep 规则集合程序，先回放到它前面的计划，再把它的每条规则单独应用到这份计划上，"
                + "只列出单独应用就能改变计划的规则（匹配顺序与执行类型沿用程序自身的设置）");
        for (String pathText : paths.split(";")) {
            String[] parts = pathText.split("\\.");
            int[] path = new int[parts.length];
            for (int i = 0; i < parts.length; i++) {
                path[i] = Integer.parseInt(parts[i]);
            }
            traceRules(sql, path);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static void traceRules(String sql, int[] path) throws Exception {
        FlinkChainedProgram<StreamOptimizeContext> chain = buildChain();
        List<String> names = chain.getProgramNames();
        // the program addressed by the path, and the plan in front of it
        FlinkOptimizeProgram<StreamOptimizeContext> program = chain.get(names.get(path[0])).get();
        for (int d = 1; d < path.length; d++) {
            List<Tuple2> subPrograms = (List<Tuple2>) field(program, FlinkGroupProgram.class, "programs");
            program = (FlinkOptimizeProgram) subPrograms.get(path[d])._1();
        }
        if (!(program instanceof FlinkHepRuleSetProgram)) {
            throw new IllegalStateException("the program at " + Arrays.toString(path) + " is not a Hep rule-set program");
        }
        HepMatchOrder matchOrder = (HepMatchOrder) field(program, FlinkHepRuleSetProgram.class, "matchOrder");
        Object executionType = field(program, FlinkHepRuleSetProgram.class, "executionType");
        List<RelOptRule> rules = new ArrayList<>((List<RelOptRule>) field(program, FlinkRuleSetProgram.class, "rules"));
        StringBuilder label = new StringBuilder("[" + path[0] + "] " + names.get(path[0]));
        for (int d = 1; d < path.length; d++) {
            label.append(".").append(path[d]);
        }
        System.out.println(label + "  " + kind(program));
        int changedCount = 0;
        for (RelOptRule rule : rules) {
            FlinkHepRuleSetProgram single = FlinkHepRuleSetProgramBuilder.newBuilder()
                    .setHepRulesExecutionType((scala.Enumeration.Value) executionType)
                    .setHepMatchOrder(matchOrder)
                    .add(org.apache.calcite.tools.RuleSets.ofList(rule)).build();
            // rebuild the input for every rule: the plan is re-derived from a fresh root
            RelNode in = planBefore(rootOf(sql), chain, path);
            RelNode out = single.optimize(in, ctxOf(in));
            if (!digest(in).equals(digest(out))) {
                changedCount++;
                System.out.println("    单独应用即改变计划: " + rule.getClass().getSimpleName() + " [" + rule + "]");
                System.out.println(indent(treeWithChangelog(out), "        "));
            }
        }
        System.out.println("    其余 " + (rules.size() - changedCount) + " 条规则单独应用时计划不变");
    }

    /** Runs the groups and the sibling sub-programs that precede the program at `path`. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static RelNode planBefore(RelNode root, FlinkChainedProgram<StreamOptimizeContext> chain, int[] path) {
        List<String> names = chain.getProgramNames();
        Ctx ctx = ctxOf(root);
        RelNode current = root;
        for (int i = 0; i < path[0]; i++) {
            current = chain.get(names.get(i)).get().optimize(current, ctx);
        }
        FlinkOptimizeProgram<StreamOptimizeContext> program = chain.get(names.get(path[0])).get();
        for (int d = 1; d < path.length; d++) {
            List<Tuple2> subPrograms = (List<Tuple2>) field(program, FlinkGroupProgram.class, "programs");
            for (int k = 0; k < path[d]; k++) {
                current = ((FlinkOptimizeProgram) subPrograms.get(k)._1()).optimize(current, ctx);
            }
            program = (FlinkOptimizeProgram) subPrograms.get(path[d])._1();
        }
        return current;
    }

    static Ctx ctxOf(RelNode root) {
        return new Ctx(root, PLANNER.getTableConfig());
    }

    static FlinkChainedProgram<StreamOptimizeContext> buildChain() {
        return org.apache.flink.table.planner.plan.optimize.program.FlinkStreamProgram$.MODULE$
                .buildProgram(PLANNER.getTableConfig().getConfiguration());
    }

    static RelNode rootOf(String sql) {
        List<Operation> operations = PLANNER.getParser().parse(sql);
        return PLANNER.translateToRel((ModifyOperation) operations.get(0));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static RelNode replay(RelNode root, TableConfig tableConfig) {
        FlinkChainedProgram<StreamOptimizeContext> chain =
                org.apache.flink.table.planner.plan.optimize.program.FlinkStreamProgram$.MODULE$
                        .buildProgram(tableConfig.getConfiguration());
        List<String> names = chain.getProgramNames();
        Ctx ctx = new Ctx(root, tableConfig);
        RelNode current = root;
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < names.size(); i++) {
            current = runStep(chain.get(names.get(i)).get(), "[" + i + "] " + names.get(i), "", current, ctx, sb);
        }
        System.out.print(sb);
        return current;
    }

    /** Runs one program the way FlinkChainedProgram / FlinkGroupProgram do and records the plan. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static RelNode runStep(FlinkOptimizeProgram program, String label, String description, RelNode input, Ctx ctx,
            StringBuilder sb) {
        if (program instanceof FlinkGroupProgram) {
            List<Tuple2> subPrograms = (List<Tuple2>) field(program, FlinkGroupProgram.class, "programs");
            int iterations = (Integer) field(program, FlinkGroupProgram.class, "iterations");
            sb.append(label).append("  GROUP(iterations=").append(iterations).append(", sub-programs=")
                    .append(subPrograms.size()).append(")\n");
            RelNode current = input;
            for (int it = 0; it < iterations; it++) {
                for (int k = 0; k < subPrograms.size(); k++) {
                    Tuple2 sub = subPrograms.get(k);
                    String subLabel = "    " + label + "." + (k + 1) + (iterations > 1 ? "@" + (it + 1) : "");
                    current = runStep((FlinkOptimizeProgram) sub._1(), subLabel, String.valueOf(sub._2()), current, ctx, sb);
                }
            }
            return current;
        }
        // a step counts as changed when the digest differs: node attributes, changelog traits
        // and row types all take part in the digest
        String before = digest(input);
        RelNode output = program.optimize(input, ctx);
        String after = digest(output);
        boolean changed = !after.equals(before);
        sb.append(label).append("  [").append(description.isEmpty() ? "program" : description).append("] ")
                .append(kind(program)).append(" -> ").append(changed ? "CHANGED" : "unchanged").append('\n');
        if (changed) {
            sb.append(indent(treeWithChangelog(output), "      "));
        }
        return output;
    }

    /** One line about what kind of program this is, read from the program instance. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static String kind(FlinkOptimizeProgram program) {
        if (program instanceof FlinkHepRuleSetProgram) {
            Object order = field(program, FlinkHepRuleSetProgram.class, "matchOrder");
            Object executionType = field(program, FlinkHepRuleSetProgram.class, "executionType");
            return "HEP ruleset(executionType=" + executionType + ", matchOrder=" + order + ", rules="
                    + ruleCount(program) + ")";
        }
        if (program instanceof FlinkVolcanoProgram) {
            Option<RelTrait[]> traits = (Option<RelTrait[]>) field(program, FlinkVolcanoProgram.class, "requiredOutputTraits");
            return "VOLCANO ruleset(rules=" + ruleCount(program) + ", requiredOutputTraits="
                    + Arrays.toString(traits.get()) + ")";
        }
        return "CUSTOM " + program.getClass().getSimpleName();
    }

    static String describeChain() {
        FlinkChainedProgram<StreamOptimizeContext> chain = buildChain();
        List<String> names = chain.getProgramNames();
        StringBuilder sb = new StringBuilder();
        sb.append("program groups: ").append(names.size()).append('\n');
        for (int i = 0; i < names.size(); i++) {
            FlinkOptimizeProgram<StreamOptimizeContext> program = chain.get(names.get(i)).get();
            String label = "[" + i + "] " + names.get(i);
            if (program instanceof FlinkGroupProgram) {
                List<Tuple2> subPrograms = (List<Tuple2>) field(program, FlinkGroupProgram.class, "programs");
                int iterations = (Integer) field(program, FlinkGroupProgram.class, "iterations");
                sb.append(label).append("  GROUP(iterations=").append(iterations).append(", sub-programs=")
                        .append(subPrograms.size()).append(")\n");
                for (int k = 0; k < subPrograms.size(); k++) {
                    Tuple2 sub = subPrograms.get(k);
                    sb.append("    ").append(label).append(".").append(k + 1).append("  \"").append(sub._2())
                            .append("\"  ").append(kind((FlinkOptimizeProgram) sub._1())).append('\n');
                }
            } else {
                sb.append(label).append("  ").append(kind(program)).append('\n');
            }
        }
        return sb.toString().trim();
    }

    static int ruleCount(FlinkOptimizeProgram program) {
        Object rules = field(program, FlinkRuleSetProgram.class, "rules");
        return rules instanceof List ? ((List<?>) rules).size() : -1;
    }

    static Object field(Object target, Class<?> declaringClass, String name) {
        try {
            Field f = declaringClass.getDeclaredField(name);
            f.setAccessible(true);
            return f.get(target);
        } catch (Exception e) {
            throw new IllegalStateException("cannot read field " + declaringClass.getSimpleName() + "." + name, e);
        }
    }

    /** The context the optimizer passes to the chain for a plan with one sink block. */
    static final class Ctx implements StreamOptimizeContext {
        private final TableConfig tableConfig;
        private final FlinkContext inner;
        private final MiniBatchInterval miniBatchInterval;

        Ctx(RelNode root, TableConfig tableConfig) {
            this.tableConfig = tableConfig;
            this.inner = org.apache.flink.table.planner.utils.ShortcutUtils.unwrapContext(root);
            if (tableConfig.get(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED)) {
                long latency = tableConfig.get(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ALLOW_LATENCY).toMillis();
                this.miniBatchInterval = new MiniBatchInterval(latency, MiniBatchMode.ProcTime);
            } else {
                this.miniBatchInterval = org.apache.flink.table.planner.plan.trait.MiniBatchIntervalTrait$.MODULE$
                        .NONE().getMiniBatchInterval();
            }
        }

        @Override
        public boolean isBatchMode() {
            return false;
        }

        @Override
        public ClassLoader getClassLoader() {
            return inner.getClassLoader();
        }

        @Override
        public TableConfig getTableConfig() {
            return tableConfig;
        }

        @Override
        public FunctionCatalog getFunctionCatalog() {
            return PLANNER.functionCatalog();
        }

        @Override
        public CatalogManager getCatalogManager() {
            return PLANNER.catalogManager();
        }

        @Override
        public ModuleManager getModuleManager() {
            return PLANNER.moduleManager();
        }

        @Override
        public RexFactory getRexFactory() {
            return inner.getRexFactory();
        }

        @Override
        public FlinkRelBuilder getFlinkRelBuilder() {
            return PLANNER.createRelBuilder();
        }

        @Override
        public boolean needFinalTimeIndicatorConversion() {
            return true;
        }

        @Override
        public boolean isUpdateBeforeRequired() {
            return false;
        }

        @Override
        public MiniBatchInterval getMiniBatchInterval() {
            return miniBatchInterval;
        }
    }

    // ----------------------------------------------------------------------------------------
    // blocks
    // ----------------------------------------------------------------------------------------

    static void describeBlocks(scala.collection.Seq<RelNode> seq) {
        scala.collection.Seq<RelNodeBlock> blocks =
                org.apache.flink.table.planner.plan.optimize.RelNodeBlockPlanBuilder$.MODULE$
                        .buildRelNodeBlockPlan(seq, PLANNER.getTableConfig().getConfiguration());
        System.out.println("sink blocks: " + blocks.size());
        int i = 0;
        for (RelNodeBlock b : scala.collection.JavaConverters.seqAsJavaListConverter(blocks).asJava()) {
            describeBlock(b, "sink block " + i, 0);
            i++;
        }
    }

    static void describeBlock(RelNodeBlock block, String name, int depth) {
        String pad = pad(depth * 2);
        System.out.println(pad + name + ": outputNode = " + firstLine(block.outputNode().explain())
                + ", children = " + block.children().size() + ", updateBeforeRequired = " + block.isUpdateBeforeRequired()
                + ", miniBatchInterval = " + block.getMiniBatchInterval());
        System.out.print(indent(block.outputNode().explain().trim(), pad + "  "));
        int i = 0;
        for (RelNodeBlock child : scala.collection.JavaConverters.seqAsJavaListConverter(block.children()).asJava()) {
            describeBlock(child, "child block " + i, depth + 1);
            i++;
        }
    }

    /** How many RelNode objects the optimized roots share (object identity, not digest). */
    static String describeSharing(List<RelNode> roots) {
        List<IdentityHashMap<RelNode, Boolean>> visitedPerRoot = new ArrayList<>();
        int[] count = new int[roots.size()];
        for (int i = 0; i < roots.size(); i++) {
            IdentityHashMap<RelNode, Boolean> visited = new IdentityHashMap<>();
            collect(roots.get(i), visited);
            visitedPerRoot.add(visited);
            count[i] = visited.size();
        }
        IdentityHashMap<RelNode, Boolean> union = new IdentityHashMap<>();
        for (IdentityHashMap<RelNode, Boolean> visited : visitedPerRoot) {
            union.putAll(visited);
        }
        int shared = 0;
        for (RelNode node : union.keySet()) {
            boolean inAll = true;
            for (IdentityHashMap<RelNode, Boolean> visited : visitedPerRoot) {
                inAll &= visited.containsKey(node);
            }
            if (inAll) {
                shared++;
            }
        }
        StringBuilder sb = new StringBuilder("-- 按对象身份统计优化后计划里的 RelNode（不是按 digest）：");
        for (int i = 0; i < roots.size(); i++) {
            sb.append("根 ").append(i).append(" 可达 ").append(count[i]).append(" 个节点；");
        }
        sb.append("并集 ").append(union.size()).append(" 个节点；两个根共有的节点 ").append(shared).append(" 个");
        return sb.toString();
    }

    static boolean plansEqual(List<RelNode> left, List<RelNode> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (int i = 0; i < left.size(); i++) {
            if (!digest(left.get(i)).equals(digest(right.get(i)))) {
                return false;
            }
        }
        return true;
    }

    static void collect(RelNode node, IdentityHashMap<RelNode, Boolean> visited) {
        if (visited.put(node, Boolean.TRUE) != null) {
            return;
        }
        for (RelNode input : node.getInputs()) {
            collect(input, visited);
        }
    }

    // ----------------------------------------------------------------------------------------
    // helpers
    // ----------------------------------------------------------------------------------------

    /** Tree-style plan as EXPLAIN prints it, plus the changelogMode of the physical nodes. */
    static String treeWithChangelog(RelNode rel) {
        return org.apache.flink.table.planner.plan.utils.FlinkRelOptUtil$.MODULE$
                .toString(rel, SqlExplainLevel.EXPPLAN_ATTRIBUTES, false, true, false, false, false).trim();
    }

    /** The planner's own digest: attributes, changelog traits and row types of every node. */
    static String digest(RelNode rel) {
        return org.apache.flink.table.planner.plan.utils.FlinkRelOptUtil$.MODULE$.getDigest(rel);
    }

    static String treeWithIds(RelNode rel) {
        return org.apache.flink.table.planner.plan.utils.FlinkRelOptUtil$.MODULE$
                .toString(rel, SqlExplainLevel.EXPPLAN_ATTRIBUTES, true, false, false, false, false).trim();
    }

    static String sectionOf(String explain, String title) {
        Matcher m = Pattern.compile("^== " + Pattern.quote(title) + " ==\\n(.*?)(?=^== |\\z)", Pattern.MULTILINE | Pattern.DOTALL)
                .matcher(explain);
        return m.find() ? m.group(1).trim() : "(section not found: " + title + ")";
    }

    static String firstLine(String text) {
        return text.split("\n")[0];
    }

    static String pad(int n) {
        return String.join("", java.util.Collections.nCopies(n, " "));
    }

    static String indent(String text, String prefix) {
        StringBuilder sb = new StringBuilder();
        for (String line : text.split("\n")) {
            sb.append(line.isEmpty() ? "" : prefix + line).append('\n');
        }
        return sb.toString();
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
