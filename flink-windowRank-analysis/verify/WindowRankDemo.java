import java.io.FileWriter;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CloseableIterator;

/**
 * Runs the Window Top-N (WindowRank) SQL cases of this micro-project on a NATIVE Flink 1.19
 * distribution (an in-process MiniCluster, parallelism 1, REST port 0) and prints every case:
 * its SQL, the EXPLAIN output and the collected changelog.
 *
 * <p>The rows are the same fixed input as data/bid.csv and tools/simulate.py. The source emits
 * one row every {@link #GAP_MILLIS} and the watermark interval is 20 ms, so watermarks advance
 * between two rows: a record that belongs to an already fired window is really late here.
 *
 * <p>Usage: java -cp "verify/out:$CLASSPATH" WindowRankDemo (run from the project root; the SQL
 * files are read from ./sql, the outputs go to ./demo-out and ./data).
 */
public class WindowRankDemo {

    static final long GAP_MILLIS = 150L;
    static final String OUT_DIR = "demo-out";
    static final String DATA_DIR = "data";

    static final TypeInformation<Row> BID_TYPE =
            Types.ROW_NAMED(new String[] {"auction", "bidder", "price", "dateTime"},
                    Types.LONG, Types.LONG, Types.LONG, Types.LOCAL_DATE_TIME);

    /** (auction, bidder, price, dateTime): two auctions, two 10-second windows, one tie. */
    static final Object[][] BID_ROWS = {
        {1007L, 101L, 80L, "2026-12-10 10:00:01"},
        {1007L, 102L, 120L, "2026-12-10 10:00:03"},
        {1007L, 103L, 95L, "2026-12-10 10:00:04"},
        {1007L, 104L, 60L, "2026-12-10 10:00:06"},
        {1007L, 105L, 120L, "2026-12-10 10:00:08"},
        {1007L, 106L, 75L, "2026-12-10 10:00:09"},
        {2001L, 201L, 300L, "2026-12-10 10:00:02"},
        {2001L, 202L, 10L, "2026-12-10 10:00:05"},
        {1007L, 107L, 50L, "2026-12-10 10:00:14"},
        {1007L, 108L, 45L, "2026-12-10 10:00:12"},
        {1007L, 109L, 30L, "2026-12-10 10:00:16"},
        {2001L, 203L, 20L, "2026-12-10 10:00:13"}
    };

    /** The same rows, plus one late record for the first window right after the 10:00:14 row. */
    static final Object[][] BID_LATE_ROWS = {
        {1007L, 101L, 80L, "2026-12-10 10:00:01"},
        {1007L, 102L, 120L, "2026-12-10 10:00:03"},
        {1007L, 103L, 95L, "2026-12-10 10:00:04"},
        {1007L, 104L, 60L, "2026-12-10 10:00:06"},
        {1007L, 105L, 120L, "2026-12-10 10:00:08"},
        {1007L, 106L, 75L, "2026-12-10 10:00:09"},
        {2001L, 201L, 300L, "2026-12-10 10:00:02"},
        {2001L, 202L, 10L, "2026-12-10 10:00:05"},
        {1007L, 107L, 50L, "2026-12-10 10:00:14"},
        {1007L, 110L, 200L, "2026-12-10 10:00:05"},
        {1007L, 108L, 45L, "2026-12-10 10:00:12"},
        {1007L, 109L, 30L, "2026-12-10 10:00:16"},
        {2001L, 203L, 20L, "2026-12-10 10:00:13"}
    };

    static final Schema BID_SCHEMA = Schema.newBuilder()
            .column("auction", DataTypes.BIGINT())
            .column("bidder", DataTypes.BIGINT())
            .column("price", DataTypes.BIGINT())
            .column("dateTime", DataTypes.TIMESTAMP(3))
            .watermark("dateTime", "`dateTime` - INTERVAL '4' SECOND")
            .build();

    public static void main(String[] args) throws Exception {
        Files.createDirectories(Paths.get(OUT_DIR));
        Files.createDirectories(Paths.get(DATA_DIR));
        writeCsv();
        runStreaming();
        runBatch();
    }

    // ---- environments and sources -----------------------------------------------------------

    static StreamExecutionEnvironment streamEnv() {
        Configuration conf = new Configuration();
        // do not bind the default rest port: another cluster may be running on this machine
        conf.set(RestOptions.PORT, 0);
        conf.setString("rest.bind-address", "localhost");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1, conf);
        env.setParallelism(1);
        env.getConfig().setAutoWatermarkInterval(20L);
        return env;
    }

    /** Emits the rows INSERT-only, waiting a moment between two rows (see the class comment). */
    static class ThrottledSource implements SourceFunction<Row> {
        private static final long serialVersionUID = 1L;
        private final List<Row> rows;
        private final long gapMillis;
        private volatile boolean running = true;

        ThrottledSource(Object[][] rows, long gapMillis) {
            this.gapMillis = gapMillis;
            this.rows = new ArrayList<>();
            for (Object[] r : rows) {
                this.rows.add(insert(r));
            }
        }

        @Override
        public void run(SourceContext<Row> ctx) throws Exception {
            for (Row row : rows) {
                if (!running) {
                    return;
                }
                Thread.sleep(gapMillis);
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(row);
                }
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    static Row insert(Object[] fields) {
        Object[] copy = new Object[fields.length];
        for (int i = 0; i < fields.length; i++) {
            copy[i] = fields[i] instanceof String ? LocalDateTime.parse(((String) fields[i]).replace(' ', 'T'))
                    : fields[i];
        }
        return Row.ofKind(RowKind.INSERT, copy);
    }

    static DataStream<Row> bidStream(StreamExecutionEnvironment env, Object[][] rows) {
        return env.addSource(new ThrottledSource(rows, GAP_MILLIS)).returns(BID_TYPE);
    }

    static void writeCsv() throws Exception {
        try (PrintWriter w = new PrintWriter(new FileWriter(Paths.get(DATA_DIR, "bid.csv").toFile()))) {
            for (Object[] r : BID_ROWS) {
                w.println(r[0] + "," + r[1] + "," + r[2] + "," + r[3]);
            }
        }
    }

    // ---- streaming cases ----------------------------------------------------------------------

    static void runStreaming() throws Exception {
        StreamExecutionEnvironment env = streamEnv();
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        tEnv.createTemporaryView("bid", tEnv.fromDataStream(bidStream(env, BID_ROWS), BID_SCHEMA));
        tEnv.createTemporaryView("bid_late", tEnv.fromDataStream(bidStream(env, BID_LATE_ROWS), BID_SCHEMA));

        // the same rows with a processing-time column instead of an event-time one
        tEnv.createTemporaryView(
                "bid_pt",
                tEnv.fromDataStream(
                        env.fromCollection(Arrays.asList(insert(BID_ROWS[0]), insert(BID_ROWS[1]),
                                insert(BID_ROWS[2])), BID_TYPE),
                        Schema.newBuilder()
                                .column("auction", DataTypes.BIGINT())
                                .column("bidder", DataTypes.BIGINT())
                                .column("price", DataTypes.BIGINT())
                                .columnByExpression("pt", "proctime()")
                                .build()));

        // a changelog input: one INSERT followed by an update of the same bid
        List<Row> updates = new ArrayList<>();
        updates.add(insert(BID_ROWS[0]));
        updates.add(insert(BID_ROWS[1]));
        updates.add(Row.ofKind(RowKind.UPDATE_BEFORE, 1007L, 102L, 120L, LocalDateTime.parse("2026-12-10T10:00:03")));
        updates.add(Row.ofKind(RowKind.UPDATE_AFTER, 1007L, 102L, 125L, LocalDateTime.parse("2026-12-10T10:00:03")));
        tEnv.createTemporaryView(
                "bid_updates",
                tEnv.fromChangelogStream(env.fromCollection(updates, BID_TYPE), BID_SCHEMA));

        String[] cases = {
            "caseA_tumble_top3", "caseB_tumble_late", "caseC_tumble_offset", "caseD_tumble_no_rownum",
            "caseE_hop_top2", "caseF_cumulate_top2", "caseM_session_top2",
            "caseJ_partition_without_window", "caseK_top1_dedup", "caseP_window_start_only",
            "caseG_rank_function", "caseH_proctime", "caseI_no_rank_end", "caseO_no_rank_end_asc",
            "caseL_update_input"
        };
        for (String name : cases) {
            runCase(tEnv, name, true);
        }
    }

    // ---- batch case ----------------------------------------------------------------------------

    static void runBatch() throws Exception {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        String csv = Paths.get(DATA_DIR, "bid.csv").toAbsolutePath().toString().replace("\\", "/");
        tEnv.executeSql(
                "CREATE TABLE bid_batch (auction BIGINT, bidder BIGINT, price BIGINT, `dateTime` TIMESTAMP(3)) WITH (\n"
                        + "  'connector' = 'filesystem',\n"
                        + "  'path' = 'file://" + csv + "',\n"
                        + "  'format' = 'csv')");
        runCase(tEnv, "caseN_batch_top3", false);
    }

    // ---- one case ------------------------------------------------------------------------------

    static void runCase(TableEnvironment tEnv, String name, boolean streaming) throws Exception {
        System.out.println("#### BEGIN " + name);
        String sql = new String(Files.readAllBytes(Paths.get("sql", name + ".sql")));
        System.out.println("---- SQL");
        System.out.println(sql.trim());
        try {
            System.out.println("---- PLAN");
            System.out.println(tEnv.explainSql(sql).trim());
            if (streaming) {
                System.out.println("---- PLAN WITH CHANGELOG MODE");
                System.out.println(tEnv.explainSql(sql, ExplainDetail.CHANGELOG_MODE).trim());
            }
            String json = tEnv.explainSql(sql, ExplainDetail.JSON_EXECUTION_PLAN);
            try (PrintWriter w =
                    new PrintWriter(new FileWriter(Paths.get(OUT_DIR, name + ".explain.txt").toFile()))) {
                w.println(json);
            }
            System.out.println("---- OUTPUT");
            TableResult result = tEnv.executeSql(sql);
            try (CloseableIterator<Row> it = result.collect()) {
                while (it.hasNext()) {
                    System.out.println(it.next());
                }
            }
        } catch (Throwable t) {
            // explainSql translates the ExecNodes too, so a rejected query already fails here
            Throwable root = t;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            System.out.println("---- ERROR");
            System.out.println(t.getClass().getName() + ": " + t.getMessage());
            if (root != t) {
                System.out.println("root cause: " + root.getClass().getName() + ": " + root.getMessage());
            }
            for (int i = 0; i < Math.min(6, t.getStackTrace().length); i++) {
                System.out.println("    at " + t.getStackTrace()[i]);
            }
            if (root != t) {
                for (int i = 0; i < Math.min(10, root.getStackTrace().length); i++) {
                    System.out.println("    root at " + root.getStackTrace()[i]);
                }
            }
        }
        System.out.println("#### END " + name);
    }
}
