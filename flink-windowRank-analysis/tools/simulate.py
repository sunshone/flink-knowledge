#!/usr/bin/env python3
"""Line-by-line port of the Flink 1.19 classes behind Window Top-N, plus the three checks of its data.

Ported classes (flink-table-runtime, every method names its original):

    TopNBuffer                 operators/rank/TopNBuffer.java
    TopNRecordsCombiner        operators/rank/window/combines/TopNRecordsCombiner.java
    RecordsWindowBuffer        operators/aggregate/window/buffers/RecordsWindowBuffer.java
    WindowRankProcessor        operators/rank/window/processors/WindowRankProcessor.java
    WindowAggOperator          operators/window/tvf/common/WindowAggOperator.java (the four callbacks)

The walkthrough data (demo-out/walkthrough.json) is only used after all three checks pass:

    1. unit tests      expected outputs of WindowRankOperatorTest (three tests, transcribed below)
    2. real job        collected output of sql/caseA..caseD in demo-out/demo-output.txt
    3. original class  internal state after every step, recorded by verify/WindowRankProbe.java
                       in demo-out/state-probe.json

Usage: python3 tools/simulate.py
"""

import collections
import datetime
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LONG_MIN, LONG_MAX = -(2 ** 63), 2 ** 63 - 1
# The labels of data/walkthrough-inputs.txt are wall-clock times of this day (machine time zone,
# the same that WindowRankProbe uses when it parses them).
BASE_DATE = "%Y-%m-%d"

WindowKey = collections.namedtuple("WindowKey", "window key")


# ---- time labels ---------------------------------------------------------------------------

def millis(label):
    """'10:00:10' or '10:00:09.999' -> epoch millis of 2026-12-10 in the local time zone."""
    if label == "MAX":
        return LONG_MAX
    if label == "MIN":
        return LONG_MIN
    fmt = BASE_DATE + (" %H:%M:%S.%f" if "." in label else " %H:%M:%S")
    return int(datetime.datetime.strptime("2026-12-10 " + label, fmt).timestamp() * 1000)


def label(ms):
    if ms == LONG_MAX:
        return "MAX"
    if ms == LONG_MIN:
        return "MIN"
    base = datetime.datetime.fromtimestamp(ms // 1000).strftime("%H:%M:%S")
    return base if ms % 1000 == 0 else "%s.%03d" % (base, ms % 1000)


def is_window_fired(window_end, progress):
    """TimeWindowUtil.isWindowFired (UTC): progress >= windowEnd - 1."""
    if window_end == LONG_MAX:
        return False
    return progress >= window_end - 1


def comparator(ascending):
    """The generated sort key comparator: negative when the first key sorts before the second."""
    def cmp(a, b):
        if a == b:
            return 0
        if a < b:
            return -1 if ascending else 1
        return 1 if ascending else -1
    return cmp


# ---- TopNBuffer ------------------------------------------------------------------------------

class TopNBuffer:
    """TreeMap<sortKey, Collection<RowData>> that also counts its records."""

    def __init__(self, cmp):
        self.cmp = cmp
        self.keys = []        # kept sorted by cmp
        self.values = []
        self.current_top_num = 0

    def _search(self, sort_key):
        """Index of the group of sort_key, or -(insertion point) - 1 when it is absent."""
        lo, hi = 0, len(self.keys)
        while lo < hi:
            mid = (lo + hi) // 2
            if self.cmp(self.keys[mid], sort_key) < 0:
                lo = mid + 1
            else:
                hi = mid
        if lo < len(self.keys) and self.cmp(self.keys[lo], sort_key) == 0:
            return lo
        return -lo - 1

    def put(self, sort_key, value):
        self.current_top_num += 1
        i = self._search(sort_key)
        if i < 0:
            i = -i - 1
            self.keys.insert(i, sort_key)
            self.values.insert(i, [])
        self.values[i].append(value)
        return len(self.values[i])

    def put_all(self, sort_key, values):
        i = self._search(sort_key)
        if i < 0:
            i = -i - 1
            self.keys.insert(i, sort_key)
            self.values.insert(i, [])
            old = 0
        else:
            old = len(self.values[i])
        self.values[i] = list(values)
        self.current_top_num += len(values) - old

    def last_entry(self):
        return (self.keys[-1], self.values[-1]) if self.keys else None

    def entry_set(self):
        return list(zip(self.keys, self.values))

    def check_sort_key_in_buffer_range(self, sort_key, top_num):
        worst = self.last_entry()
        if worst is None:
            return True
        if self.cmp(sort_key, worst[0]) < 0:
            return True
        return self.current_top_num < top_num


# ---- state and timers --------------------------------------------------------------------------

class KeyedState:
    """MapState "window_rank": key -> namespace (window_end) -> sort key -> list of rows."""

    def __init__(self):
        self.store = {}

    def get(self, key, window, sort_key):
        return self.store.get(key, {}).get(window, {}).get(sort_key)

    def put(self, key, window, sort_key, rows):
        self.store.setdefault(key, {}).setdefault(window, {})[sort_key] = rows

    def iterator(self, key, window):
        return list(self.store.get(key, {}).get(window, {}).items())

    def clear(self, key, window):
        group = self.store.get(key, {}).get(window)
        if group is not None:
            group.clear()


class Timers:
    """Event-time timers (timestamp, key, namespace). Timers of one timestamp fire in an
    order that Flink does not define; here it is (key, namespace)."""

    def __init__(self):
        self.set = set()

    def register_event_time_timer(self, ts, key, namespace):
        self.set.add((ts, key, namespace))

    def due(self, watermark):
        fire = sorted(t for t in self.set if t[0] <= watermark)
        self.set.difference_update(fire)
        return fire


# ---- TopNRecordsCombiner, RecordsWindowBuffer ---------------------------------------------------

class TopNRecordsCombiner:
    def __init__(self, state, timers, cmp, top_n, sort_idx):
        self.state, self.timers, self.cmp = state, timers, cmp
        self.top_n = top_n
        self.sort_idx = sort_idx

    def combine(self, window_key, records):
        # step 1: load all incremental records into TopNBuffer
        buffer = TopNBuffer(self.cmp)
        for kind, row in records:
            if kind not in ("+I", "+U"):     # isAccumulateMsg: INSERT or UPDATE_AFTER only
                raise UnsupportedOperationException("Window rank does not support input RowKind: %s" % kind)
            sort_key = row[self.sort_idx]
            if buffer.check_sort_key_in_buffer_range(sort_key, self.top_n):
                buffer.put(sort_key, list(row))               # recordSerializer.copy(record)
        # step 2: flush data in TopNBuffer into state
        for sort_key, values in buffer.entry_set():
            exists = self.state.get(window_key.key, window_key.window, sort_key) or []
            exists.extend(values)
            self.state.put(window_key.key, window_key.window, sort_key, exists)
        # step 3: register timer for current window (event-time mode)
        self.timers.register_event_time_timer(window_key.window - 1, window_key.key, window_key.window)


class UnsupportedOperationException(Exception):
    pass


class RecordsWindowBuffer:
    """The rows of every (window, key) group in memory; minSliceEnd tracks the next window to fire."""

    def __init__(self, combiner):
        self.combiner = combiner
        self.groups = collections.OrderedDict()
        self.min_slice_end = LONG_MAX

    def add_element(self, key, slice_end, element):
        self.min_slice_end = min(slice_end, self.min_slice_end)
        self.groups.setdefault(WindowKey(slice_end, key), []).append(list(element))

    def advance_progress(self, progress):
        if is_window_fired(self.min_slice_end, progress):
            self.flush()

    def flush(self):
        if self.groups:
            for window_key, rows in self.groups.items():
                self.combiner.combine(window_key, [("+I", r) for r in rows])
            self.groups = collections.OrderedDict()
            self.min_slice_end = LONG_MAX


# ---- the operator -----------------------------------------------------------------------------

class WindowAggOperator:
    """WindowAggOperator with a WindowRankProcessor (the logic of both classes, top down)."""

    def __init__(self, rank_start, rank_end, rownum, cmp, key_idx, sort_idx, end_idx):
        self.rank_start, self.rank_end, self.rownum = rank_start, rank_end, rownum
        self.cmp, self.key_idx, self.sort_idx, self.end_idx = cmp, key_idx, sort_idx, end_idx
        self.state = KeyedState()
        self.timers = Timers()
        # WindowRankOperatorBuilder.build: combinerFactory uses rankEnd as topN
        self.buffer = RecordsWindowBuffer(
            TopNRecordsCombiner(self.state, self.timers, cmp, rank_end, sort_idx))
        self.current_progress = LONG_MIN      # WindowRankProcessor.currentProgress
        self.current_watermark = LONG_MIN     # TableStreamOperator.currentWatermark
        self.current_key = None
        self.out = []
        self.num_late = 0

    def process_element(self, row):
        """WindowAggOperator.processElement -> WindowRankProcessor.processElement."""
        self.current_key = row[self.key_idx]
        slice_end = row[self.end_idx]
        if is_window_fired(slice_end, self.current_progress):
            self.num_late += 1                 # WindowAggOperator: lateRecordsDroppedRate.markEvent()
            return True                        # element is late and should be dropped
        self.buffer.add_element(self.current_key, slice_end, row)
        return False

    def advance_progress(self, progress):
        """WindowRankProcessor.advanceProgress."""
        if progress > self.current_progress:
            self.current_progress = progress
            self.buffer.advance_progress(progress)

    def process_watermark(self, mark):
        """WindowAggOperator.processWatermark: advance the progress, then let the timers fire."""
        if mark > self.current_watermark:
            self.advance_progress(mark)
            self.current_watermark = mark      # super.processWatermark(mark)
            for ts, key, window in self.timers.due(mark):       # InternalTimerServiceImpl.advanceWatermark
                self.current_key = key                          # WindowAggOperator.onTimer: setCurrentKey
                self.fire_window(ts, window)
                self.clear_window(ts, window)

    def fire_window(self, timer_ts, window_end):
        """WindowRankProcessor.fireWindow."""
        buffer = TopNBuffer(self.cmp)
        for sort_key, rows in self.state.iterator(self.current_key, window_end):
            if buffer.check_sort_key_in_buffer_range(sort_key, self.rank_end):
                buffer.put_all(sort_key, rows)
        current_rank = 1
        entries = buffer.entry_set()
        i = 0
        while i < len(entries) and current_rank <= self.rank_end:
            rows = entries[i][1]
            j = 0
            while j < len(rows) and current_rank <= self.rank_end:
                if self.rank_start <= current_rank <= self.rank_end:
                    out = list(rows[j])
                    if self.rownum:
                        out.append(current_rank)        # JoinedRowData(inputRow, [rank]), RowKind INSERT
                    self.out.append(out)
                current_rank += 1
                j += 1
            i += 1

    def clear_window(self, timer_ts, window_end):
        """WindowRankProcessor.clearWindow."""
        self.state.clear(self.current_key, window_end)

    def prepare_snapshot_pre_barrier(self):
        """WindowAggOperator.prepareSnapshotPreBarrier -> WindowRankProcessor.prepareCheckpoint."""
        self.buffer.flush()


# ---- walkthrough steps --------------------------------------------------------------------------

def load_walkthrough_inputs():
    cases = collections.OrderedDict()
    for line in open(os.path.join(ROOT, "data", "walkthrough-inputs.txt"), encoding="utf-8"):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        p = line.split()
        if p[0] == "case":
            cases[p[1]] = {"rankStart": int(p[2]), "rankEnd": int(p[3]), "rownum": p[4] == "true", "steps": []}
        elif p[0] == "row":
            cases[list(cases)[-1]]["steps"].append(("row", [int(p[1]), int(p[2]), int(p[3]), millis(p[4])], p[4]))
        elif p[0] == "wm":
            cases[list(cases)[-1]]["steps"].append(("wm", millis(p[1]), p[1]))
        else:
            cases[list(cases)[-1]]["steps"].append(("ckpt",))
    return cases


def buffer_snapshot(op):
    """[[auction, window_end, [[bidder, price], ...]], ...] of the memory buffer."""
    return sorted([[k.key, label(k.window), [r[1:3] for r in rows]]
                   for k, rows in op.buffer.groups.items()])


def state_snapshot(op):
    """[[auction, window_end, [[price, [[bidder, price], ...]], ...]], ...] of the keyed state."""
    out = []
    for key, windows in op.state.store.items():
        for window, group in windows.items():
            if group:
                out.append([key, label(window),
                            sorted([[sk, [r[1:3] for r in rows]] for sk, rows in group.items()])])
    return sorted(out)


def run_walkthrough(spec):
    """One case: a list with the state after every step, in the format of the probe."""
    op = WindowAggOperator(spec["rankStart"], spec["rankEnd"], spec["rownum"], comparator(False), 0, 2, 3)
    steps = []
    for st in spec["steps"]:
        op.out = []
        if st[0] == "row":
            op.process_element(st[1])
            shown = ["ROW", st[1][:3] + [st[2]]]
        elif st[0] == "wm":
            op.process_watermark(st[1])
            shown = ["WM", st[2]]
        else:
            op.prepare_snapshot_pre_barrier()
            shown = ["CKPT"]
        out = []
        for row in op.out:
            fields = row[:3] + [label(row[3])] + list(row[4:])
            out.append(["+I", fields])
        steps.append({
            "in": shown,
            "out": out,
            "buffer": buffer_snapshot(op),
            "state": state_snapshot(op),
            "timers": [[label(ts), key, label(window)] for ts, key, window in sorted(op.timers.set)],
            "progress": label(op.current_watermark),
            "late": op.num_late,
        })
    return {"operator": "WindowRankProcessor", "function": "WindowRankProcessor",
            "rankStart": spec["rankStart"], "rankEnd": spec["rankEnd"], "rownum": spec["rownum"],
            "steps": steps}


# ---- check 1: the unit tests of Flink -------------------------------------------------------------

# WindowRankOperatorTest.java:142-246 (testTop2Windows), the same rows for the other two tests
UNIT_ROWS = [("key2", 1, 999), ("key2", 4, 999), ("key2", 5, 999), ("key2", 3, 999), ("key2", 2, 1999),
             ("key2", 7, 3999), ("key2", 8, 3999), ("key2", 1, 3999),
             ("key1", 2, 999), ("key1", 1, 999), ("key1", 3, 999), ("key1", 3, 999), ("key1", 4, 1999),
             ("key1", 6, 1999), ("key1", 7, 1999)]
UNIT_TESTS = {
    # test name -> (rankStart, rankEnd, rownum, expected rows per watermark round)
    "testTop2Windows": (1, 2, True, [
        [("key1", 1, 999, 1), ("key1", 2, 999, 2), ("key2", 1, 999, 1), ("key2", 3, 999, 2)],
        [("key1", 4, 1999, 1), ("key1", 6, 1999, 2), ("key2", 2, 1999, 1)],
        [("key2", 1, 3999, 1), ("key2", 7, 3999, 2)],
        [],
    ]),
    "testTop2WindowsWithOffset": (2, 2, True, [
        [("key1", 2, 999, 2), ("key2", 3, 999, 2)],
        [("key1", 6, 1999, 2)],
        [("key2", 7, 3999, 2)],
    ]),
    "testTop2WindowsWithoutRankNumber": (1, 2, False, [
        [("key1", 1, 999), ("key1", 2, 999), ("key2", 1, 999), ("key2", 3, 999)],
        [("key1", 4, 1999), ("key1", 6, 1999), ("key2", 2, 1999)],
        [("key2", 1, 3999), ("key2", 7, 3999)],
    ]),
}


def check_unit_tests():
    failures = 0
    for name, (start, end, rownum, rounds) in UNIT_TESTS.items():
        # the test comparator orders the sort key ascending (IntRecordComparator)
        op = WindowAggOperator(start, end, rownum, comparator(True), 0, 1, 2)
        for key, sort, window_end in UNIT_ROWS:
            op.process_element([key, sort, window_end])
        watermarks = [999, 1999, 3999, 4999][:len(rounds)]
        got = []
        for wm in watermarks:
            if wm == 3999:
                # the test snapshots and restores the operator here: state and timers come back
                # from the snapshot, the memory buffer was flushed by prepareSnapshotPreBarrier
                op.prepare_snapshot_pre_barrier()
            op.out = []
            if wm == 4999:
                op.process_element(["key2", 1, 3500])       # late element, should be dropped
            op.process_watermark(wm)
            got.append(sorted([tuple(r) for r in op.out], key=lambda r: r[0]))   # assertOutputEqualsSorted
        want = [sorted([tuple(r) for r in rows], key=lambda r: r[0]) for rows in rounds]
        late_ok = (op.num_late == 1) if len(rounds) == 4 else (op.num_late == 0)
        if got == want and late_ok:
            print("ok   %s: %d watermark rounds match the expected output%s" % (
                name, len(rounds), ", the late element was dropped" if len(rounds) == 4 else ""))
        else:
            failures += 1
            print("FAIL %s" % name)
            for i, (g, w) in enumerate(zip(got, want)):
                if g != w:
                    print("   round %d: got %s, expected %s" % (i + 1, g, w))
    return failures


# ---- check 2: the real job output ------------------------------------------------------------------

WALK_TO_SQL = {"walk_top3": "caseA_tumble_top3", "walk_late": "caseB_tumble_late",
               "walk_offset": "caseC_tumble_offset", "walk_no_rownum": "caseD_tumble_no_rownum"}


def parse_time(text):
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M"):
        try:
            return datetime.datetime.strptime(text, fmt)
        except ValueError:
            pass
    raise ValueError(text)


def job_rows(case):
    """The '+I[...]' lines of one case in demo-output.txt -> [(window_end, auction, bidder, price, rank)]."""
    text = open(os.path.join(ROOT, "demo-out", "demo-output.txt"), encoding="utf-8").read()
    block = text.split("#### BEGIN " + case, 1)[1].split("#### END", 1)[0]
    rows = []
    for kind, body in re.findall(r"^([+-][IUD])\[(.*)\]$", block, re.M):
        f = [x.strip() for x in body.split(",")]
        end = parse_time(f[1])                  # LocalDateTime.toString() drops zero seconds
        rows.append((end.strftime("%H:%M:%S"), int(f[2]), int(f[3]), int(f[4]),
                     int(f[5]) if len(f) > 5 else None))
    return rows


def check_real_job(walk):
    failures = 0
    for case, sql in WALK_TO_SQL.items():
        real = job_rows(sql)
        sim = []
        for st in walk[case]["steps"]:
            for kind, f in st["out"]:
                sim.append((f[3], f[0], f[1], f[2], f[4] if len(f) > 4 else None))
        # rows of one window and auction keep their order; the order between different keys
        # depends on the timer queue and is not part of the contract
        group = lambda rows: sorted((r for r in rows), key=lambda r: (r[0], r[1]))
        if group(real) == group(sim):
            print("ok   %s == %s: %d rows, the same rows for every window and auction" % (
                case, sql, len(sim)))
        else:
            failures += 1
            print("FAIL %s != %s" % (case, sql))
            print("   real: %s" % group(real))
            print("   simulated: %s" % group(sim))
    return failures


# ---- check 3: the internal state of the original classes --------------------------------------------

def canon(groups):
    """Groups in any order, the sort key entries of a group in any order (the heap state backend
    and the fake of the probe do not promise one)."""
    out = []
    for key, window, entries in groups:
        entries = sorted(entries, key=lambda e: e[0]) if entries and isinstance(entries[0][0], int) else entries
        out.append([key, window, entries])
    return sorted(out, key=lambda g: json.dumps(g))


def check_probe(walk):
    probe = json.load(open(os.path.join(ROOT, "demo-out", "state-probe.json"), encoding="utf-8"))
    failures = 0
    for case, steps in probe.items():
        sim = walk[case]["steps"]
        if len(steps) != len(sim):
            failures += 1
            print("FAIL %s: %d probe steps, %d simulated steps" % (case, len(steps), len(sim)))
            continue
        for i, (real, s) in enumerate(zip(steps, sim)):
            checks = {
                "input": real["in"] == s["in"],
                "output": real["out"] == s["out"],
                "buffer": canon(real["buffer"]) == canon(s["buffer"]),
                "state": canon(real["state"]) == canon(s["state"]),
                "timers": sorted(map(tuple, real["timers"])) == sorted(map(tuple, s["timers"])),
                "progress": real["progress"] == s["progress"],
                "late": real["late"] == s["late"],
            }
            bad = [k for k, ok in checks.items() if not ok]
            if bad:
                failures += 1
                print("FAIL %s step %d: %s" % (case, i + 1, ", ".join(bad)))
                for k in bad:
                    print("   real:     %s" % json.dumps(real.get(k if k != "output" else "out"), ensure_ascii=False))
                    print("   simulated: %s" % json.dumps(s.get(k if k != "output" else "out"), ensure_ascii=False))
            else:
                print("ok   %s step %2d: input, output, buffer, state, timers, progress and late count match" % (
                    case, i + 1))
    return failures


def main():
    walk = collections.OrderedDict()
    for name, spec in load_walkthrough_inputs().items():
        walk[name] = run_walkthrough(spec)
        walk[name]["sqlCase"] = WALK_TO_SQL.get(name)
    print("== 1. Python port vs the unit tests (WindowRankOperatorTest)")
    failures = check_unit_tests()
    print("== 2. Python port vs the real job output (demo-out/demo-output.txt)")
    failures += check_real_job(walk)
    print("== 3. Python port vs the original WindowRankProcessor (demo-out/state-probe.json)")
    failures += check_probe(walk)
    with open(os.path.join(ROOT, "demo-out", "walkthrough.json"), "w", encoding="utf-8") as f:
        json.dump(walk, f, ensure_ascii=False, indent=1)
    print("FAILURES: %d" % failures)
    print("walkthrough data: demo-out/walkthrough.json (%d cases)" % len(walk))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
