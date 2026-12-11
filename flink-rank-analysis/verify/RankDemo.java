import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CloseableIterator;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;

/**
 * Runs the Top-N / Rank SQL cases of this micro-project on a real Flink cluster (an in-process
 * MiniCluster, parallelism 1) and prints the physical plan followed by the changelog output.
 *
 * <p>Usage: java -cp "verify/out:$FLINK_HOME/lib/*" RankDemo [outputDir] (run from the project
 * root, the SQL files are read from ./sql).
 */
public class RankDemo {

    static String outDir = "demo-out";

    static final TypeInformation<Row> SALES_TYPE =
            Types.ROW_NAMED(new String[] {"category", "product", "sales"},
                    Types.STRING, Types.STRING, Types.LONG);
    static final TypeInformation<Row> CLICKS_TYPE =
            Types.ROW_NAMED(new String[] {"category", "product"}, Types.STRING, Types.STRING);
    static final TypeInformation<Row> ORDERS_TYPE =
            Types.ROW_NAMED(new String[] {"category", "product", "amount"},
                    Types.STRING, Types.STRING, Types.LONG);
    static final TypeInformation<Row> LIMITS_TYPE =
            Types.ROW_NAMED(new String[] {"category", "product", "sales", "max_n"},
                    Types.STRING, Types.STRING, Types.LONG, Types.LONG);

    public static void main(String[] args) throws Exception {
        if (args.length > 0) {
            outDir = args[0];
        }
        Files.createDirectories(Paths.get(outDir));
        runStreaming();
        runBatch();
    }

    static StreamExecutionEnvironment streamEnv() {
        Configuration conf = new Configuration();
        // do not bind the default rest port: another cluster may be running on this machine
        conf.set(RestOptions.PORT, 0);
        conf.setString("rest.bind-address", "localhost");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1, conf);
        env.setParallelism(1);
        return env;
    }

    static DataStream<Row> source(StreamExecutionEnvironment env, TypeInformation<Row> type,
            Row... rows) {
        return env.fromCollection(Arrays.asList(rows), type);
    }

    static Row insert(Object... fields) {
        return Row.ofKind(RowKind.INSERT, fields);
    }

    static void runStreaming() throws Exception {
        StreamExecutionEnvironment env = streamEnv();
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        // append-only source: (category, product, sales)
        tEnv.createTemporaryView(
                "sales_src",
                tEnv.fromDataStream(
                        source(env, SALES_TYPE,
                                insert("book", "b1", 12L),
                                insert("book", "b2", 19L),
                                insert("book", "b3", 11L),
                                insert("book", "b4", 11L),
                                insert("fruit", "f1", 33L),
                                insert("fruit", "f2", 44L),
                                insert("fruit", "f3", 22L)),
                        Schema.newBuilder()
                                .column("category", DataTypes.STRING())
                                .column("product", DataTypes.STRING())
                                .column("sales", DataTypes.BIGINT())
                                .build()));

        // the same rows in an arrival order that makes a row enter the Top-2 and be evicted later
        tEnv.createTemporaryView(
                "sales_evict_src",
                tEnv.fromDataStream(
                        source(env, SALES_TYPE,
                                insert("book", "b1", 12L),
                                insert("book", "b3", 11L),
                                insert("book", "b2", 19L),
                                insert("book", "b4", 11L),
                                insert("fruit", "f1", 33L),
                                insert("fruit", "f3", 22L),
                                insert("fruit", "f2", 44L)),
                        Schema.newBuilder()
                                .column("category", DataTypes.STRING())
                                .column("product", DataTypes.STRING())
                                .column("sales", DataTypes.BIGINT())
                                .build()));

        // append-only click stream with duplicates: (category, product)
        tEnv.createTemporaryView(
                "clicks_src",
                tEnv.fromDataStream(
                        source(env, CLICKS_TYPE,
                                insert("book", "b1"),
                                insert("book", "b2"),
                                insert("book", "b3"),
                                insert("book", "b3"),
                                insert("book", "b2"),
                                insert("book", "b3"),
                                insert("fruit", "f1"),
                                insert("fruit", "f2"),
                                insert("fruit", "f1")),
                        Schema.newBuilder()
                                .column("category", DataTypes.STRING())
                                .column("product", DataTypes.STRING())
                                .build()));

        // append-only orders: (category, product, amount), a product may occur more than once
        tEnv.createTemporaryView(
                "orders_src",
                tEnv.fromDataStream(
                        source(env, ORDERS_TYPE,
                                insert("book", "b1", 12L),
                                insert("book", "b2", 19L),
                                insert("book", "b3", 11L),
                                insert("book", "b1", 10L),
                                insert("book", "b2", -10L),
                                insert("fruit", "f1", 33L),
                                insert("fruit", "f2", 44L)),
                        Schema.newBuilder()
                                .column("category", DataTypes.STRING())
                                .column("product", DataTypes.STRING())
                                .column("amount", DataTypes.BIGINT())
                                .build()));

        // append-only source with a processing-time column: (category, product, proctime)
        tEnv.createTemporaryView(
                "timed_src",
                tEnv.fromDataStream(
                        source(env, CLICKS_TYPE,
                                insert("book", "b1"),
                                insert("book", "b2"),
                                insert("book", "b3"),
                                insert("fruit", "f1"),
                                insert("fruit", "f2"),
                                insert("fruit", "f3")),
                        Schema.newBuilder()
                                .column("category", DataTypes.STRING())
                                .column("product", DataTypes.STRING())
                                .columnByExpression("proctime", "proctime()")
                                .build()));

        // append-only source carrying its own Top-N bound: (category, product, sales, max_n)
        tEnv.createTemporaryView(
                "limits_src",
                tEnv.fromDataStream(
                        source(env, LIMITS_TYPE,
                                insert("book", "b1", 12L, 2L),
                                insert("book", "b2", 19L, 2L),
                                insert("book", "b3", 11L, 2L),
                                insert("fruit", "f1", 33L, 1L),
                                insert("fruit", "f2", 44L, 1L)),
                        Schema.newBuilder()
                                .column("category", DataTypes.STRING())
                                .column("product", DataTypes.STRING())
                                .column("sales", DataTypes.BIGINT())
                                .column("max_n", DataTypes.BIGINT())
                                .build()));

        String[] sqlFiles =
                new String[] {
                    "caseA_top2_rownum",
                    "caseB_top2_no_rownum",
                    "caseA2_top2_rownum_evict",
                    "caseB2_top2_no_rownum_evict",
                    "caseC_updatefast",
                    "caseD_retract",
                    "caseE_firstn_proctime",
                    "caseF_fast_top1",
                    "caseG_variable_rank_range"
                };
        for (String name : sqlFiles) {
            String sql = new String(Files.readAllBytes(Paths.get("sql", name + ".sql")));
            runCase(tEnv, name, sql, true);
        }
        // RANK() / DENSE_RANK() are accepted by the logical Rank rule but rejected when the
        // StreamExecRank node is translated into a Transformation
        String[] unsupported = new String[] {"caseJ_stream_rank", "caseK_stream_dense_rank"};
        for (String name : unsupported) {
            String sql = new String(Files.readAllBytes(Paths.get("sql", name + ".sql")));
            runUnsupportedCase(tEnv, name, sql);
        }
    }

    static void runUnsupportedCase(TableEnvironment tEnv, String name, String sql) {
        System.out.println("#### BEGIN " + name);
        System.out.println("---- SQL");
        System.out.println(sql.trim());
        System.out.println("---- PLAN");
        try {
            System.out.println(tEnv.explainSql(sql).trim());
            System.out.println("---- OUTPUT");
            TableResult result = tEnv.executeSql(sql);
            try (CloseableIterator<Row> it = result.collect()) {
                while (it.hasNext()) {
                    System.out.println(it.next());
                }
            }
        } catch (Throwable t) {
            Throwable root = t;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            System.out.println("---- ERROR");
            System.out.println(t.getClass().getName() + ": " + t.getMessage());
            if (root != t) {
                System.out.println("root cause: " + root.getClass().getName() + ": " + root.getMessage());
            }
            for (int i = 0; i < Math.min(12, t.getStackTrace().length); i++) {
                System.out.println("    at " + t.getStackTrace()[i]);
            }
        }
        System.out.println("#### END " + name);
    }

    static TableEnvironment batchEnv() {
        return TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    }

    static void runBatch() throws Exception {
        TableEnvironment tEnv = batchEnv();
        // batch mode reads the same fixed input from a CSV file
        Path csv = Paths.get(outDir).toAbsolutePath().resolve("sales_src.csv");
        try (PrintWriter w = new PrintWriter(new FileWriter(csv.toFile()))) {
            w.println("book,b1,12");
            w.println("book,b2,19");
            w.println("book,b3,11");
            w.println("book,b4,11");
            w.println("fruit,f1,33");
            w.println("fruit,f2,44");
            w.println("fruit,f3,22");
        }
        tEnv.executeSql(
                "CREATE TABLE sales_src (category STRING, product STRING, sales BIGINT) WITH (\n"
                        + "  'connector' = 'filesystem',\n"
                        + "  'path' = 'file://"
                        + csv.toString().replace("\\", "/")
                        + "',\n"
                        + "  'format' = 'csv')");
        String[] sqlFiles = new String[] {"caseH_batch_rank", "caseI_batch_rownumber", "caseL_batch_dense_rank"};
        for (String name : sqlFiles) {
            String sql = new String(Files.readAllBytes(Paths.get("sql", name + ".sql")));
            runCase(tEnv, name, sql, false);
        }
    }

    static void runCase(TableEnvironment tEnv, String name, String sql, boolean changelogMode)
            throws Exception {
        System.out.println("#### BEGIN " + name);
        System.out.println("---- SQL");
        System.out.println(sql.trim());
        System.out.println("---- PLAN");
        System.out.println(tEnv.explainSql(sql).trim());
        if (changelogMode) {
            System.out.println("---- PLAN WITH CHANGELOG MODE");
            System.out.println(tEnv.explainSql(sql, ExplainDetail.CHANGELOG_MODE).trim());
        }
        String json = tEnv.explainSql(sql, ExplainDetail.JSON_EXECUTION_PLAN);
        try (PrintWriter w =
                new PrintWriter(new FileWriter(Paths.get(outDir, name + ".explain.txt").toFile()))) {
            w.println(json);
        }
        System.out.println("---- OUTPUT");
        TableResult result = tEnv.executeSql(sql);
        try (CloseableIterator<Row> it = result.collect()) {
            while (it.hasNext()) {
                System.out.println(it.next());
            }
        }
        System.out.println("#### END " + name);
    }
}
