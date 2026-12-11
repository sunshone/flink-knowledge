import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.generated.GeneratedRecordComparator;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.RecordComparator;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.rank.AbstractTopNFunction;
import org.apache.flink.table.runtime.operators.rank.AppendOnlyTopNFunction;
import org.apache.flink.table.runtime.operators.rank.ComparableRecordComparator;
import org.apache.flink.table.runtime.operators.rank.ConstantRankRange;
import org.apache.flink.table.runtime.operators.rank.RankRange;
import org.apache.flink.table.runtime.operators.rank.RankType;
import org.apache.flink.table.runtime.operators.rank.RetractableTopNFunction;
import org.apache.flink.table.runtime.operators.rank.TopNBuffer;
import org.apache.flink.table.runtime.operators.rank.UpdatableTopNFunction;
import org.apache.flink.streaming.api.operators.KeyContext;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.util.StateConfigUtil;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Feeds the walkthrough inputs to the REAL functions of flink-table-runtime (with an in-memory
 * fake of the Flink state) and prints the state of the current partition after every row, so that
 * the state columns of the walkthrough can be checked against the original implementation.
 *
 * <p>Usage: java -cp "verify/out:$FLINK_HOME/lib/*" StateProbe > demo-out/state-probe.json
 */
public class StateProbe {

    static final InternalTypeInfo<RowData> TYPE =
            InternalTypeInfo.ofFields(new VarCharType(VarCharType.MAX_LENGTH), new VarCharType(VarCharType.MAX_LENGTH), new BigIntType());

    static class Ctx implements KeyContext {
        Object key;

        public Object getCurrentKey() { return key; }

        public void setCurrentKey(Object k) { key = k; }
    }

    /** Per-key storage of the fake state: every access resolves the map of the CURRENT key. */
    @SuppressWarnings("unchecked")
    static Map<Object, Object> storage(Ctx ctx, Map<Object, Map<String, Object>> states, String name) {
        return (Map<Object, Object>) states.computeIfAbsent(ctx.key, k -> new HashMap<>())
                .computeIfAbsent(name, n -> new LinkedHashMap<>());
    }

    static class FakeMapState implements MapState<Object, Object> {
        final Ctx ctx;
        final Map<Object, Map<String, Object>> states;
        final String name;

        FakeMapState(Ctx ctx, Map<Object, Map<String, Object>> states, String name) {
            this.ctx = ctx; this.states = states; this.name = name;
        }

        Map<Object, Object> map() { return storage(ctx, states, name); }

        public Object get(Object k) { return map().get(k); }
        public void put(Object k, Object v) { map().put(k, v); }
        public void putAll(Map<Object, Object> m) { map().putAll(m); }
        public void remove(Object k) { map().remove(k); }
        public boolean contains(Object k) { return map().containsKey(k); }
        public Iterable<Map.Entry<Object, Object>> entries() { return map().entrySet(); }
        public Iterable<Object> keys() { return map().keySet(); }
        public Iterable<Object> values() { return map().values(); }
        public Iterator<Map.Entry<Object, Object>> iterator() { return map().entrySet().iterator(); }
        public boolean isEmpty() { return map().isEmpty(); }
        public void clear() { map().clear(); }
    }

    static class FakeValueState implements ValueState<Object> {
        final Ctx ctx;
        final Map<Object, Map<String, Object>> states;
        final String name;

        FakeValueState(Ctx ctx, Map<Object, Map<String, Object>> states, String name) {
            this.ctx = ctx; this.states = states; this.name = name;
        }

        Map<Object, Object> map() { return storage(ctx, states, name); }

        public Object value() { return map().get("value"); }
        public void update(Object value) { map().put("value", value); }
        public void clear() { map().remove("value"); }
    }

    @SuppressWarnings("unchecked")
    static RuntimeContext runtime(Ctx ctx, Map<Object, Map<String, Object>> states) {
        Object metrics = METRICS;
        return (RuntimeContext) Proxy.newProxyInstance(StateProbe.class.getClassLoader(),
                new Class<?>[] {RuntimeContext.class}, new InvocationHandler() {
                    public Object invoke(Object proxy, Method method, Object[] args) {
                        switch (method.getName()) {
                            case "getUserCodeClassLoader":
                                return StateProbe.class.getClassLoader();
                            case "getMetricGroup":
                                return metrics;
                            case "getState":
                            case "getMapState":
                                String name = method.getName() + ":" + ((StateDescriptor) args[0]).getName();
                                return method.getName().equals("getState")
                                        ? new FakeValueState(ctx, states, name) : new FakeMapState(ctx, states, name);
                            default:
                                return null;
                        }
                    }
                });
    }

    static RowDataKeySelector selector(int[] fields) {
        return new RowDataKeySelector() {
            public RowData getKey(RowData row) {
                GenericRowData key = new GenericRowData(fields.length);
                for (int i = 0; i < fields.length; i++) {
                    key.setField(i, RowData.createFieldGetter(TYPE.toRowType().getTypeAt(fields[i]), fields[i]).getFieldOrNull(row));
                }
                return key;
            }
            public InternalTypeInfo<RowData> getProducedType() {
                String[] names = new String[fields.length];
                org.apache.flink.table.types.logical.LogicalType[] types = new org.apache.flink.table.types.logical.LogicalType[fields.length];
                for (int i = 0; i < fields.length; i++) {
                    names[i] = "f" + fields[i];
                    types[i] = TYPE.toRowType().getTypeAt(fields[i]);
                }
                return InternalTypeInfo.of(org.apache.flink.table.types.logical.RowType.of(types));
            }
        };
    }

    static final Object METRICS = unregisteredMetrics();

    static Object unregisteredMetrics() {
        try {
            java.lang.reflect.Constructor<?> ctor = Class.forName(
                    "org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups$UnregisteredOperatorMetricGroup")
                    .getDeclaredConstructor();
            ctor.setAccessible(true);
            return ctor.newInstance();
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    static final GeneratedRecordComparator DESC = new GeneratedRecordComparator("", "", new Object[0]) {
        public RecordComparator newInstance(ClassLoader cl) {
            return (o1, o2) -> Long.compare(o2.getLong(0), o1.getLong(0));
        }
    };

    static final GeneratedRecordComparator ASC = new GeneratedRecordComparator("", "", new Object[0]) {
        public RecordComparator newInstance(ClassLoader cl) {
            return (o1, o2) -> Long.compare(o1.getLong(0), o2.getLong(0));
        }
    };

    static final GeneratedRecordEqualiser EQUALISER = new GeneratedRecordEqualiser("", "", new Object[0]) {
        public RecordEqualiser newInstance(ClassLoader cl) {
            return (o1, o2) -> {
                for (int i = 0; i < 3; i++) {
                    Object a = RowData.createFieldGetter(TYPE.toRowType().getTypeAt(i), i).getFieldOrNull(o1);
                    Object b = RowData.createFieldGetter(TYPE.toRowType().getTypeAt(i), i).getFieldOrNull(o2);
                    if (a == null ? b != null : !a.equals(b)) { return false; }
                }
                return true;
            };
        }
    };

    static String json(Object o) throws Exception {
        if (o == null) { return "null"; }
        if (o instanceof Number) { return o.toString(); }
        if (o instanceof String || o instanceof StringData) { return "\"" + o.toString() + "\""; }
        if (o instanceof GenericRowData) {
            List<String> parts = new ArrayList<>();
            for (Object f : (Object[]) field(o, GenericRowData.class, "fields")) { parts.add(json(f)); }
            return "[" + String.join(",", parts) + "]";
        }
        if (o instanceof org.apache.flink.table.data.utils.JoinedRowData) {
            List<String> parts = new ArrayList<>();
            for (String part : new String[] {"row1", "row2"}) {
                parts.add(json(field(o, org.apache.flink.table.data.utils.JoinedRowData.class, part)));
            }
            return "[" + String.join(",", parts) + "]";
        }
        if (o instanceof Map.Entry) {
            Map.Entry<?, ?> e = (Map.Entry<?, ?>) o;
            return "[" + json(e.getKey()) + "," + json(e.getValue()) + "]";
        }
        if (o instanceof org.apache.flink.api.java.tuple.Tuple2) {
            return "[" + json(((org.apache.flink.api.java.tuple.Tuple2<?, ?>) o).f0) + ","
                    + json(((org.apache.flink.api.java.tuple.Tuple2<?, ?>) o).f1) + "]";
        }
        if (o instanceof RowData) {
            throw new IllegalStateException("unexpected RowData implementation " + o.getClass());
        }
        if (o instanceof Collection) {
            List<String> parts = new ArrayList<>();
            for (Object e : (Collection<?>) o) { parts.add(json(e)); }
            return "[" + String.join(",", parts) + "]";
        }
        if (o instanceof Map) {
            List<String> parts = new ArrayList<>();
            for (Map.Entry<?, ?> e : ((Map<?, ?>) o).entrySet()) { parts.add(json(e.getKey()) + ":" + json(e.getValue())); }
            return "{" + String.join(",", parts) + "}";
        }
        return "\"" + o.toString().replace("\"", "'") + "\"";
    }

    static Object field(Object target, Class<?> cls, String name) throws Exception {
        Field f = cls.getDeclaredField(name);
        f.setAccessible(true);
        return f.get(target);
    }

    static RowData copy(RowData r) {
        GenericRowData c = new GenericRowData(r.getArity());
        for (int i = 0; i < r.getArity(); i++) {
            Object f;
            try {
                f = RowData.createFieldGetter(i < 3 ? TYPE.toRowType().getTypeAt(i) : new BigIntType(), i).getFieldOrNull(r);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            c.setField(i, f);
        }
        c.setRowKind(r.getRowKind());
        return c;
    }

    static RowData row(String category, String product, long value) {
        GenericRowData r = new GenericRowData(3);
        r.setField(0, StringData.fromString(category));
        r.setField(1, StringData.fromString(product));
        r.setField(2, value);
        return r;
    }

    /** Runs one case and prints JSON: [{in, out, state}, ...]; state = {partitionKey: {...}}. */
    static void run(String name, AbstractTopNFunction function, Ctx ctx, Map<Object, Map<String, Object>> states,
                    List<RowData> inputs) throws Exception {
        function.setRuntimeContext(runtime(ctx, states));
        function.setKeyContext(ctx);
        function.open((org.apache.flink.api.common.functions.OpenContext) null);
        List<String> steps = new ArrayList<>();
        for (RowData input : inputs) {
            // the functions may overwrite the RowKind of the input row, record it first
            String in = "[" + json(input.getRowKind().shortString()) + "," + json(input) + "]";
            List<RowData> out = new ArrayList<>();
            Collector<RowData> collector = new Collector<RowData>() {
                public void collect(RowData r) { out.add(copy(r)); }
                public void close() {}
            };
            ctx.setCurrentKey(GenericRowData.of(input.getString(0)));
            function.processElement(input, null, collector);
            List<String> messages = new ArrayList<>();
            for (RowData r : out) {
                messages.add(json(r.getRowKind().shortString()) + "," + json(r));
            }
            List<Object> state = new ArrayList<>();
            state.add(snapshot(name, function, ctx));
            steps.add("{\"in\":" + in + ",\"out\":["
                    + String.join(",", messages) + "],\"state\":" + json(state) + "}");
        }
        System.out.println("\"" + name + "\":[" + String.join(",", steps) + "]");
    }

    static Object snapshot(String name, AbstractTopNFunction function, Ctx ctx) throws Exception {
        Map<String, Object> partition = new LinkedHashMap<>();
        if (function instanceof AppendOnlyTopNFunction) {
            TopNBuffer buffer = (TopNBuffer) field(function, AppendOnlyTopNFunction.class, "buffer");
            MapState<?, ?> data = (MapState<?, ?>) field(function, AppendOnlyTopNFunction.class, "dataState");
            List<Object> rows = new ArrayList<>();
            for (Map.Entry<RowData, Collection<RowData>> e : buffer.entrySet()) {
                for (RowData r : e.getValue()) { rows.add(java.util.Arrays.asList(e.getKey(), r)); }
            }
            partition.put("buffer", rows);
            partition.put("dataState", data.entries());
        } else if (function instanceof UpdatableTopNFunction) {
            Object current = ctx.key;
            ((org.apache.flink.streaming.api.checkpoint.CheckpointedFunction) function)
                    .snapshotState((org.apache.flink.runtime.state.FunctionSnapshotContext) null);
            ctx.setCurrentKey(current);
            TopNBuffer buffer = (TopNBuffer) field(function, UpdatableTopNFunction.class, "buffer");
            Map<RowData, Object> rowKeyMap = (Map<RowData, Object>) field(function, UpdatableTopNFunction.class, "rowKeyMap");
            MapState<?, ?> data = (MapState<?, ?>) field(function, UpdatableTopNFunction.class, "dataState");
            List<Object> rows = new ArrayList<>();
            for (Map.Entry<RowData, Collection<RowData>> e : buffer.entrySet()) {
                for (RowData rowKey : e.getValue()) {
                    Object rankRow = rowKeyMap.get(rowKey);
                    rows.add(java.util.Arrays.asList(e.getKey(), field(rankRow, rankRow.getClass(), "row")));
                }
            }
            partition.put("buffer", rows);
            List<Object> entries = new ArrayList<>();
            for (Map.Entry<?, ?> e : data.entries()) { entries.add(e.getValue()); }
            partition.put("dataState", entries);
        } else if (function instanceof RetractableTopNFunction) {
            MapState<?, ?> data = (MapState<?, ?>) field(function, RetractableTopNFunction.class, "dataState");
            ValueState<?> treeMap = (ValueState<?>) field(function, RetractableTopNFunction.class, "treeMap");
            List<Object> sorted = new ArrayList<>();
            for (Map.Entry<?, ?> e : ((java.util.SortedMap<?, ?>) treeMap.value()).entrySet()) {
                sorted.add(java.util.Arrays.asList(e.getKey(), e.getValue()));
            }
            partition.put("sortedMap", sorted);
            partition.put("dataState", data.entries());
        }
        return java.util.Arrays.asList(((RowData) ctx.key).getString(0).toString(), partition);
    }

    public static void main(String[] args) throws Exception {
        StateTtlConfig ttl = StateConfigUtil.createTtlConfig(0);
        RankRange top2 = new ConstantRankRange(1, 2);
        RowDataKeySelector sortKey = selector(new int[] {2});
        RowDataKeySelector rowKey = selector(new int[] {1});
        List<RowData> sales = new ArrayList<>();
        String[][] salesRows = {{"book", "b1", "12"}, {"book", "b2", "19"}, {"book", "b3", "11"}, {"book", "b4", "11"},
                {"fruit", "f1", "33"}, {"fruit", "f2", "44"}, {"fruit", "f3", "22"}};
        for (String[] r : salesRows) { sales.add(row(r[0], r[1], Long.parseLong(r[2]))); }
        List<RowData> evict = new ArrayList<>();
        String[][] evictRows = {{"book", "b1", "12"}, {"book", "b3", "11"}, {"book", "b2", "19"}, {"book", "b4", "11"},
                {"fruit", "f1", "33"}, {"fruit", "f3", "22"}, {"fruit", "f2", "44"}};
        for (String[] r : evictRows) { evict.add(row(r[0], r[1], Long.parseLong(r[2]))); }

        List<AbstractTopNFunction> functions = new ArrayList<>();
        List<String> names = new ArrayList<>();
        List<List<RowData>> inputs = new ArrayList<>();
        functions.add(new AppendOnlyTopNFunction(ttl, TYPE, DESC, sortKey, RankType.ROW_NUMBER, top2, true, true, 10000));
        names.add("caseA");
        inputs.add(sales);
        functions.add(new AppendOnlyTopNFunction(ttl, TYPE, DESC, sortKey, RankType.ROW_NUMBER, top2, true, false, 10000));
        names.add("caseB");
        inputs.add(sales);
        functions.add(new AppendOnlyTopNFunction(ttl, TYPE, DESC, sortKey, RankType.ROW_NUMBER, top2, true, true, 10000));
        names.add("caseA2");
        inputs.add(evict);
        functions.add(new AppendOnlyTopNFunction(ttl, TYPE, DESC, sortKey, RankType.ROW_NUMBER, top2, true, false, 10000));
        names.add("caseB2");
        inputs.add(evict);

        // Case C: rows of the upstream COUNT(*) aggregate, ordered by the clicks
        String[][] clicks = {{"book", "b1"}, {"book", "b2"}, {"book", "b3"}, {"book", "b3"}, {"book", "b2"}, {"book", "b3"},
                {"fruit", "f1"}, {"fruit", "f2"}, {"fruit", "f1"}};
        Map<String, Long> counts = new HashMap<>();
        List<RowData> caseC = new ArrayList<>();
        for (String[] c : clicks) {
            long n = counts.merge(c[0] + "|" + c[1], 1L, Long::sum);
            GenericRowData r = (GenericRowData) row(c[0], c[1], n);
            r.setRowKind(n == 1 ? RowKind.INSERT : RowKind.UPDATE_AFTER);
            caseC.add(r);
        }
        functions.add(new UpdatableTopNFunction(ttl, TYPE, rowKey, DESC, sortKey, RankType.ROW_NUMBER, top2, true, true, 10000));
        names.add("caseC");
        inputs.add(caseC);

        // Case D: rows of the upstream SUM(amount) aggregate, ordered by the orders
        String[][] orders = {{"book", "b1", "12"}, {"book", "b2", "19"}, {"book", "b3", "11"}, {"book", "b1", "10"},
                {"book", "b2", "-10"}, {"fruit", "f1", "33"}, {"fruit", "f2", "44"}};
        Map<String, Long> sums = new HashMap<>();
        List<RowData> caseD = new ArrayList<>();
        for (String[] o : orders) {
            long old = sums.getOrDefault(o[0] + "|" + o[1], 0L);
            long now = old + Long.parseLong(o[2]);
            if (old != 0) {
                GenericRowData before = (GenericRowData) row(o[0], o[1], old);
                before.setRowKind(RowKind.UPDATE_BEFORE);
                caseD.add(before);
            }
            GenericRowData after = (GenericRowData) row(o[0], o[1], now);
            after.setRowKind(old == 0 ? RowKind.INSERT : RowKind.UPDATE_AFTER);
            caseD.add(after);
            sums.put(o[0] + "|" + o[1], now);
        }
        functions.add(new RetractableTopNFunction(ttl, TYPE, new ComparableRecordComparator(DESC, new int[] {2},
                new org.apache.flink.table.types.logical.LogicalType[] {new BigIntType()}, new boolean[] {false},
                new boolean[] {true}), sortKey, RankType.ROW_NUMBER, top2, EQUALISER, true, true));
        names.add("caseD");
        inputs.add(caseD);
        System.out.println("{");
        for (int i = 0; i < functions.size(); i++) {
            if (i > 0) { System.out.println(","); }
            run(names.get(i), functions.get(i), new Ctx(), new HashMap<>(), inputs.get(i));
        }
        System.out.println("}");
    }
}
