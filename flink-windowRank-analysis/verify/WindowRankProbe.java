import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Future;

import org.apache.flink.api.common.TaskInfoImpl;
import org.apache.flink.api.common.accumulators.Accumulator;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.functions.util.RuntimeUDFContext;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.memory.MemoryManager;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.internal.InternalMapState;
import org.apache.flink.streaming.api.operators.InternalTimerService;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.runtime.generated.GeneratedRecordComparator;
import org.apache.flink.table.runtime.generated.RecordComparator;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.aggregate.window.buffers.RecordsWindowBuffer;
import org.apache.flink.table.runtime.operators.rank.window.combines.TopNRecordsCombiner;
import org.apache.flink.table.runtime.operators.rank.window.processors.WindowRankProcessor;
import org.apache.flink.table.runtime.operators.window.tvf.common.WindowProcessor;
import org.apache.flink.table.runtime.operators.window.tvf.state.WindowMapState;
import org.apache.flink.table.runtime.typeutils.AbstractRowDataSerializer;
import org.apache.flink.table.runtime.typeutils.BinaryRowDataSerializer;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.PagedTypeSerializer;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.util.KeyValueIterator;
import org.apache.flink.table.runtime.util.WindowKey;
import org.apache.flink.table.runtime.util.collections.binary.AbstractBytesMultiMap;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

/**
 * Feeds the walkthrough inputs (data/walkthrough-inputs.txt) to the ORIGINAL classes of
 * flink-table-runtime: WindowRankProcessor, RecordsWindowBuffer, TopNRecordsCombiner, TopNBuffer and
 * WindowMapState are the real ones; only the keyed state backend and the timer service are replaced
 * by in-memory fakes. After every step the internal state is recorded
 * (demo-out/state-probe.json), so tools/simulate.py can be checked against it.
 *
 * <p>The four lines of WindowAggOperator that call the processor (processElement, processWatermark,
 * onTimer, prepareSnapshotPreBarrier) are repeated by this driver.
 *
 * <p>Usage: java -cp "verify/out:$CLASSPATH" WindowRankProbe (run from the project root).
 */
public class WindowRankProbe {

    static final RowType IN_TYPE =
            RowType.of(new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType()});
    static final RowType OUT_TYPE = RowType.of(
            new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(),
                    new BigIntType()});
    static final int WINDOW_END_INDEX = 3;
    static final Object OWNER = new Object();

    /** Everything a WindowRankProcessor instance keeps besides its private fields. */
    static final class Fake {
        RowData currentKey;
        Long namespace;
        long watermark = Long.MIN_VALUE;
        long late;
        // key -> windowEnd -> sortKey -> [sort key row, list of rows]
        final Map<Long, Map<Long, Map<Long, Object[]>>> store = new TreeMap<>();
        final TreeSet<Timer> timers = new TreeSet<>();
    }

    static final class Timer implements Comparable<Timer> {
        final long ts;
        final long key;
        final long window;
        final RowData keyRow;

        Timer(long ts, long key, long window, RowData keyRow) {
            this.ts = ts;
            this.key = key;
            this.window = window;
            this.keyRow = keyRow;
        }

        @Override
        public int compareTo(Timer o) {
            int c = Long.compare(ts, o.ts);
            if (c == 0) {
                c = Long.compare(key, o.key);
            }
            return c != 0 ? c : Long.compare(window, o.window);
        }
    }

    // ---- in-memory stand-ins for the keyed state backend and the timer service ------------------

    static Map<Long, Object[]> group(Fake f) {
        Map<Long, Map<Long, Object[]>> byWindow = f.store.get(f.currentKey.getLong(0));
        return byWindow == null ? null : byWindow.get(f.namespace);
    }

    @SuppressWarnings("unchecked")
    static InternalMapState<RowData, Long, RowData, List<RowData>> mapState(
            Fake f, TypeSerializer<RowData> sortKeySer) {
        return (InternalMapState<RowData, Long, RowData, List<RowData>>) Proxy.newProxyInstance(
                WindowRankProbe.class.getClassLoader(),
                new Class<?>[] {InternalMapState.class},
                (proxy, m, a) -> {
                    switch (m.getName()) {
                        case "setCurrentNamespace":
                            f.namespace = (Long) a[0];
                            return null;
                        case "getCurrentNamespace":
                            return f.namespace;
                        case "get": {
                            Map<Long, Object[]> g = group(f);
                            Object[] e = g == null ? null : g.get(((RowData) a[0]).getLong(0));
                            return e == null ? null : e[1];
                        }
                        case "put":
                            f.store.computeIfAbsent(f.currentKey.getLong(0), k -> new LinkedHashMap<>())
                                    .computeIfAbsent(f.namespace, k -> new LinkedHashMap<>())
                                    .put(((RowData) a[0]).getLong(0),
                                            new Object[] {sortKeySer.copy((RowData) a[0]), a[1]});
                            return null;
                        case "remove": {
                            Map<Long, Object[]> g = group(f);
                            if (g != null) {
                                g.remove(((RowData) a[0]).getLong(0));
                            }
                            return null;
                        }
                        case "contains": {
                            Map<Long, Object[]> g = group(f);
                            return g != null && g.containsKey(((RowData) a[0]).getLong(0));
                        }
                        case "clear": {
                            Map<Long, Object[]> g = group(f);
                            if (g != null) {
                                g.clear();
                            }
                            return null;
                        }
                        case "iterator": {
                            List<Map.Entry<RowData, List<RowData>>> out = new ArrayList<>();
                            Map<Long, Object[]> g = group(f);
                            if (g != null) {
                                for (Object[] e : g.values()) {
                                    out.add(entry((RowData) e[0], (List<RowData>) e[1]));
                                }
                            }
                            return out.iterator();
                        }
                        case "isEmpty": {
                            Map<Long, Object[]> g = group(f);
                            return g == null || g.isEmpty();
                        }
                        case "toString":
                            return "FakeMapState";
                        default:
                            throw new UnsupportedOperationException(m.getName());
                    }
                });
    }

    static Map.Entry<RowData, List<RowData>> entry(RowData key, List<RowData> value) {
        return new Map.Entry<RowData, List<RowData>>() {
            @Override
            public RowData getKey() {
                return key;
            }

            @Override
            public List<RowData> getValue() {
                return value;
            }

            @Override
            public List<RowData> setValue(List<RowData> value1) {
                throw new UnsupportedOperationException();
            }
        };
    }

    @SuppressWarnings("unchecked")
    static KeyedStateBackend<RowData> backend(Fake f, InternalMapState<RowData, Long, RowData, List<RowData>> ms) {
        return (KeyedStateBackend<RowData>) Proxy.newProxyInstance(
                WindowRankProbe.class.getClassLoader(),
                new Class<?>[] {KeyedStateBackend.class},
                (proxy, m, a) -> {
                    switch (m.getName()) {
                        case "getOrCreateKeyedState":
                            return ms;
                        case "setCurrentKey":
                            f.currentKey = (RowData) a[0];
                            return null;
                        case "getCurrentKey":
                            return f.currentKey;
                        case "isSafeToReuseKVState":
                            return false;
                        case "getNumberOfKeyGroups":
                            return 1;
                        case "toString":
                            return "FakeKeyedStateBackend";
                        default:
                            throw new UnsupportedOperationException(m.getName());
                    }
                });
    }

    @SuppressWarnings("unchecked")
    static InternalTimerService<Long> timerService(Fake f) {
        return (InternalTimerService<Long>) Proxy.newProxyInstance(
                WindowRankProbe.class.getClassLoader(),
                new Class<?>[] {InternalTimerService.class},
                (proxy, m, a) -> {
                    switch (m.getName()) {
                        case "registerEventTimeTimer":
                            f.timers.add(new Timer((Long) a[1], f.currentKey.getLong(0), (Long) a[0],
                                    f.currentKey));
                            return null;
                        case "currentWatermark":
                            return f.watermark;
                        case "currentProcessingTime":
                            return 0L;
                        case "numEventTimeTimers":
                            return f.timers.size();
                        case "numProcessingTimeTimers":
                            return 0;
                        case "toString":
                            return "FakeTimerService";
                        default:
                            throw new UnsupportedOperationException(m.getName());
                    }
                });
    }

    // ---- one case -------------------------------------------------------------------------------

    static RowData row(long... values) {
        BinaryRowData r = new BinaryRowData(values.length);
        BinaryRowWriter w = new BinaryRowWriter(r);
        for (int i = 0; i < values.length; i++) {
            w.writeLong(i, values[i]);
        }
        w.complete();
        return r;
    }

    static String label(long millis) {
        if (millis == Long.MAX_VALUE) {
            return "MAX";
        }
        if (millis == Long.MIN_VALUE) {
            return "MIN";
        }
        String s = new SimpleDateFormat("HH:mm:ss").format(new Date(millis));
        String ms = new SimpleDateFormat("SSS").format(new Date(millis));
        return "000".equals(ms) ? s : s + "." + ms;
    }

    static long millis(String label) {
        return "MAX".equals(label) ? Long.MAX_VALUE : Timestamp.valueOf("2026-12-10 " + label).getTime();
    }

    /** Minimal JSON writer: nested lists, strings and numbers. */
    static String js(Object v) {
        if (v instanceof Iterable) {
            StringBuilder b = new StringBuilder("[");
            boolean first = true;
            for (Object e : (Iterable<?>) v) {
                if (!first) {
                    b.append(", ");
                }
                first = false;
                b.append(js(e));
            }
            return b.append(']').toString();
        }
        return v instanceof String ? "\"" + v + "\"" : String.valueOf(v);
    }

    /** (auction, windowEnd, rows as [bidder, price]) of every group that sits in the memory buffer. */
    static List<Object> bufferOf(WindowRankProcessor proc) throws Exception {
        Field f1 = WindowRankProcessor.class.getDeclaredField("windowBuffer");
        f1.setAccessible(true);
        Field f2 = RecordsWindowBuffer.class.getDeclaredField("recordsBuffer");
        f2.setAccessible(true);
        AbstractBytesMultiMap<?> mm = (AbstractBytesMultiMap<?>) f2.get(f1.get(proc));
        List<Object> out = new ArrayList<>();
        KeyValueIterator it = (KeyValueIterator) mm.getEntryIterator(true);
        while (it.advanceNext()) {
            WindowKey k = (WindowKey) it.getKey();
            List<Object> rows = new ArrayList<>();
            Iterator<?> vs = (Iterator<?>) it.getValue();
            while (vs.hasNext()) {
                RowData r = (RowData) vs.next();
                rows.add(List.of(r.getLong(1), r.getLong(2)));
            }
            out.add(List.of(k.getKey().getLong(0), label(k.getWindow()), rows));
        }
        return out;
    }

    static List<Object> stateOf(Fake f) {
        List<Object> out = new ArrayList<>();
        for (Map.Entry<Long, Map<Long, Map<Long, Object[]>>> k : f.store.entrySet()) {
            for (Map.Entry<Long, Map<Long, Object[]>> w : k.getValue().entrySet()) {
                if (w.getValue().isEmpty()) {
                    continue;
                }
                List<Object> entries = new ArrayList<>();
                for (Map.Entry<Long, Object[]> e : w.getValue().entrySet()) {
                    List<Object> rows = new ArrayList<>();
                    for (RowData r : (List<RowData>) e.getValue()[1]) {
                        rows.add(List.of(r.getLong(1), r.getLong(2)));
                    }
                    entries.add(List.of(e.getKey(), rows));
                }
                out.add(List.of(k.getKey(), label(w.getKey()), entries));
            }
        }
        return out;
    }

    static void runCase(String name, long rankStart, long rankEnd, boolean rownum, List<String[]> steps)
            throws Exception {
        Fake fake = new Fake();
        RowDataSerializer inputSer = new RowDataSerializer(IN_TYPE);
        BinaryRowDataSerializer keySer = new BinaryRowDataSerializer(1);
        @SuppressWarnings("unchecked")
        PagedTypeSerializer<RowData> pagedKeySer = (PagedTypeSerializer<RowData>) (PagedTypeSerializer<?>) keySer;
        RowDataKeySelector keySelector = new RowDataKeySelector() {
            private static final long serialVersionUID = 1L;

            @Override
            public RowData getKey(RowData value) {
                return row(value.getLong(0));
            }

            @Override
            public InternalTypeInfo<RowData> getProducedType() {
                return InternalTypeInfo.of(RowType.of(new BigIntType()));
            }
        };
        RowDataKeySelector sortKeySelector = new RowDataKeySelector() {
            private static final long serialVersionUID = 1L;

            @Override
            public RowData getKey(RowData value) {
                return row(value.getLong(2));
            }

            @Override
            public InternalTypeInfo<RowData> getProducedType() {
                return InternalTypeInfo.of(RowType.of(new BigIntType()));
            }
        };
        // price DESC: the "smaller" sort key is the higher price
        RecordComparator cmp = (o1, o2) -> Long.compare(o2.getLong(0), o1.getLong(0));
        GeneratedRecordComparator generated = new GeneratedRecordComparator("", "", new Object[0]) {
            private static final long serialVersionUID = 1L;

            @Override
            public RecordComparator newInstance(ClassLoader classLoader) {
                return cmp;
            }
        };
        InternalMapState<RowData, Long, RowData, List<RowData>> ms = mapState(fake, pagedKeySer);
        KeyedStateBackend<RowData> backend = backend(fake, ms);
        InternalTimerService<Long> timers = timerService(fake);
        List<RowData> out = new ArrayList<>();
        TypeSerializer<RowData> outSer = rownum ? new RowDataSerializer(OUT_TYPE) : inputSer;
        MemoryManager memory = MemoryManager.create(64L * 1024 * 1024, 32 * 1024);
        RuntimeUDFContext ctx = new RuntimeUDFContext(
                new TaskInfoImpl("probe", 1, 0, 1, 0), WindowRankProbe.class.getClassLoader(),
                new ExecutionConfig(), Map.<String, Future<org.apache.flink.core.fs.Path>>of(),
                Map.<String, Accumulator<?, ?>>of(), UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup());
        WindowProcessor.Context<Long> context = new WindowProcessor.Context<Long>() {
            @Override
            public Object getOperatorOwner() {
                return OWNER;
            }

            @Override
            public MemoryManager getMemoryManager() {
                return memory;
            }

            @Override
            public long getMemorySize() {
                return 16L * 1024 * 1024;
            }

            @Override
            public KeyedStateBackend<RowData> getKeyedStateBackend() {
                return backend;
            }

            @Override
            public InternalTimerService<Long> getTimerService() {
                return timers;
            }

            @Override
            public org.apache.flink.api.common.functions.RuntimeContext getRuntimeContext() {
                return ctx;
            }

            @Override
            public void output(RowData result) {
                out.add(outSer.copy(result));
            }
        };
        @SuppressWarnings("unchecked")
        WindowMapState<Long, List<RowData>> windowState = new WindowMapState<>(
                (InternalMapState<RowData, Long, RowData, List<RowData>>) ms);
        WindowRankProcessor proc = new WindowRankProcessor(
                inputSer, generated, keySelector.getProducedType().toSerializer(),
                new RecordsWindowBuffer.Factory(
                        pagedKeySer, inputSer,
                        new TopNRecordsCombiner.Factory(generated, sortKeySelector, inputSer, rankEnd)),
                rankStart, rankEnd, rownum, WINDOW_END_INDEX, ZoneId.of("UTC"));
        proc.open(context);
        proc.initializeWatermark(fake.watermark);

        StringBuilder b = new StringBuilder();
        for (String[] st : steps) {
            out.clear();
            List<Object> in = new ArrayList<>();
            if (st[0].equals("row")) {
                RowData r = row(Long.parseLong(st[1]), Long.parseLong(st[2]), Long.parseLong(st[3]),
                        millis(st[4]));
                in.add("ROW");
                in.add(List.of(Long.parseLong(st[1]), Long.parseLong(st[2]), Long.parseLong(st[3]), st[4]));
                // WindowAggOperator.processElement: the key context is set by the task, then
                backend.setCurrentKey(keySelector.getKey(r));
                boolean dropped = proc.processElement(fake.currentKey, r);
                if (dropped) {
                    fake.late++;
                }
            } else if (st[0].equals("wm")) {
                long wm = millis(st[1]);
                in.add("WM");
                in.add(st[1]);
                // WindowAggOperator.processWatermark: advance the progress, then fire the timers
                fake.watermark = wm;
                proc.advanceProgress(wm);
                for (Timer t : new ArrayList<>(fake.timers)) {
                    if (t.ts > wm) {
                        break;
                    }
                    fake.timers.remove(t);
                    // WindowAggOperator.onTimer
                    backend.setCurrentKey(t.keyRow);
                    proc.fireWindow(t.ts, t.window);
                    proc.clearWindow(t.ts, t.window);
                }
            } else {
                in.add("CKPT");
                // WindowAggOperator.prepareSnapshotPreBarrier
                proc.prepareCheckpoint();
            }
            List<String> outputs = new ArrayList<>();
            for (RowData r : out) {
                List<Object> fields = new ArrayList<>();
                for (int i = 0; i < r.getArity(); i++) {
                    // field 3 is window_end (epoch millis): print it as the wall-clock label
                    fields.add(i == WINDOW_END_INDEX ? label(r.getLong(i)) : (Object) r.getLong(i));
                }
                outputs.add(js(List.of("+I", fields)));
            }
            List<Object> timerList = new ArrayList<>();
            for (Timer t : fake.timers) {
                timerList.add(List.of(label(t.ts), t.key, label(t.window)));
            }
            b.append(b.length() == 0 ? "" : ",\n").append("    {\"in\": ").append(js(in))
                    .append(", \"out\": [").append(String.join(", ", outputs))
                    .append("], \"buffer\": ").append(js(bufferOf(proc)))
                    .append(", \"state\": ").append(js(stateOf(fake)))
                    .append(", \"timers\": ").append(js(timerList))
                    .append(", \"progress\": \"").append(label(fake.watermark)).append('"')
                    .append(", \"late\": ").append(fake.late).append('}');
        }
        proc.close();
        memory.shutdown();
        System.out.println("  \"" + name + "\": [\n" + b + "\n  ]");
    }

    public static void main(String[] args) throws Exception {
        List<String> lines =
                Files.readAllLines(Paths.get("data", "walkthrough-inputs.txt"), StandardCharsets.UTF_8);
        List<Object[]> cases = new ArrayList<>();
        String name = null;
        long rankStart = 0, rankEnd = 0;
        boolean rownum = false;
        List<String[]> steps = new ArrayList<>();
        for (String line : lines) {
            line = line.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            String[] p = line.split("\\s+");
            if (p[0].equals("case")) {
                if (name != null) {
                    cases.add(new Object[] {name, rankStart, rankEnd, rownum, steps});
                }
                name = p[1];
                rankStart = Long.parseLong(p[2]);
                rankEnd = Long.parseLong(p[3]);
                rownum = Boolean.parseBoolean(p[4]);
                steps = new ArrayList<>();
            } else {
                steps.add(p);
            }
        }
        cases.add(new Object[] {name, rankStart, rankEnd, rownum, steps});
        System.out.println("{");
        for (int i = 0; i < cases.size(); i++) {
            Object[] c = cases.get(i);
            runCase((String) c[0], (Long) c[1], (Long) c[2], (Boolean) c[3], (List<String[]>) c[4]);
            if (i < cases.size() - 1) {
                System.out.println(",");
            }
        }
        System.out.println("\n}");
    }
}
