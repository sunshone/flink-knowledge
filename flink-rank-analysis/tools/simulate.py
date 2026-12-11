#!/usr/bin/env python3
"""Line-by-line Python port of the Flink 1.19 rank functions.

The port mirrors the Java sources under
flink-table/flink-table-runtime/.../operators/rank/ so that every emitted
changelog message and every state mutation can be recorded per input row.

    python3 tools/simulate.py            # self-test against the unit-test expectations
    python3 tools/simulate.py --json     # also write demo-out/walkthrough.json
"""

import json
import sys
from collections import OrderedDict

INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE = "+I", "-U", "+U", "-D"
KIND_TO_JAVA = {"+I": "INSERT", "-U": "UPDATE_BEFORE", "+U": "UPDATE_AFTER", "-D": "DELETE"}


class Row:
    """A RowData: a RowKind plus the field values (content equality ignores the kind)."""

    __slots__ = ("kind", "fields")

    def __init__(self, kind, fields):
        self.kind = kind
        self.fields = tuple(fields)

    def copy(self):
        return Row(self.kind, self.fields)

    def with_kind(self, kind):
        return Row(kind, self.fields)

    def __eq__(self, other):
        return isinstance(other, Row) and self.fields == other.fields

    def __ne__(self, other):
        return not self.__eq__(other)

    def __repr__(self):
        return "%s(%s)" % (self.kind, ", ".join(repr(f) for f in self.fields))


def asc(a, b):
    return (a > b) - (a < b)


def desc(a, b):
    return -(asc(a, b))


class RankRow:
    """UpdatableTopNFunction.RankRow."""

    __slots__ = ("row", "inner_rank", "dirty")

    def __init__(self, row, inner_rank, dirty):
        self.row = row
        self.inner_rank = inner_rank
        self.dirty = dirty


class SortedEntries:
    """Shared ordering helper (what TreeMap does for TopNBuffer and the retract sorted map)."""

    def __init__(self, cmp):
        self.cmp = cmp
        self.entries = []

    def find(self, key):
        for entry in self.entries:
            if self.cmp(entry[0], key) == 0:
                return entry
        return None

    def index(self, key):
        lo, hi = 0, len(self.entries)
        while lo < hi:
            mid = (lo + hi) // 2
            if self.cmp(self.entries[mid][0], key) < 0:
                lo = mid + 1
            else:
                hi = mid
        return lo


class TopNBuffer(SortedEntries):
    """org.apache.flink.table.runtime.operators.rank.TopNBuffer."""

    def __init__(self, cmp, linked_hash_set=False):
        super().__init__(cmp)
        self.current_top_num = 0
        self.linked_hash_set = linked_hash_set

    def _collection(self):
        return OrderedDict() if self.linked_hash_set else []

    def put(self, sort_key, value):
        self.current_top_num += 1
        entry = self.find(sort_key)
        if entry is None:
            entry = [sort_key, self._collection()]
            self.entries.insert(self.index(sort_key), entry)
        collection = entry[1]
        if self.linked_hash_set:
            collection[value] = True
        else:
            collection.append(value)
        return len(collection)

    def values(self, sort_key):
        entry = self.find(sort_key)
        return [] if entry is None else list(entry[1])

    def remove(self, sort_key, value):
        entry = self.find(sort_key)
        if entry is not None:
            collection = entry[1]
            if self.linked_hash_set:
                removed = collection.pop(value, None) is not None
            else:
                try:
                    collection.remove(value)
                    removed = True
                except ValueError:
                    removed = False
            if removed:
                self.current_top_num -= 1
            if len(collection) == 0:
                self.entries.remove(entry)

    def remove_all(self, sort_key):
        entry = self.find(sort_key)
        if entry is not None:
            self.current_top_num -= len(entry[1])
            self.entries.remove(entry)

    def _last(self):
        return self.entries[-1] if self.entries else None

    def last_entry(self):
        return self._last()

    def last_element(self):
        last = self._last()
        if last is None:
            return None
        collection = last[1]
        if not collection:
            return None
        return list(collection)[-1]

    def remove_last(self):
        last = self._last()
        if last is None:
            return None
        collection = last[1]
        if not collection:
            return None
        element = list(collection)[-1]
        if self.linked_hash_set:
            del collection[element]
        else:
            del collection[-1]
        self.current_top_num -= 1
        if len(collection) == 0:
            self.entries.remove(last)
        return element

    def check_sort_key_in_buffer_range(self, sort_key, top_num):
        worst = self.last_entry()
        if worst is None:
            return True
        if self.cmp(sort_key, worst[0]) < 0:
            return True
        return self.current_top_num < top_num


class AbstractTopNFunction:
    DEFAULT_TOPN_SIZE = 100

    def __init__(self, cmp, sort_key_idx, partition_idx, rank_start=1, rank_end=None,
                 rank_end_idx=None, generate_update_before=True, output_rank_number=True,
                 row_key_idx=None, equaliser=None):
        self.row_key_idx = row_key_idx
        self.equaliser = equaliser
        self.cmp = cmp
        self.sort_key_idx = sort_key_idx
        self.partition_idx = partition_idx
        self.is_constant_rank_end = rank_end_idx is None
        self.rank_start = rank_start if self.is_constant_rank_end else -1
        self.rank_end = rank_end if self.is_constant_rank_end else -1
        self.rank_end_idx = rank_end_idx
        self.generate_update_before = generate_update_before
        self.output_rank_number = output_rank_number
        self.rank_end_state = {}
        self.invalid_rank_end = 0
        self.emitted = []
        self.states = {}

    # ----- helpers of AbstractTopNFunction -----
    def sort_key(self, row):
        return row.fields[self.sort_key_idx]

    def default_top_n_size(self):
        return self.rank_end if self.is_constant_rank_end else self.DEFAULT_TOPN_SIZE

    def init_rank_end(self, row, pk):
        if self.is_constant_rank_end:
            return self.rank_end
        previous = self.rank_end_state.get(pk)
        current = row.fields[self.rank_end_idx]
        if previous is None:
            self.rank_end_state[pk] = current
            self.rank_end = current
            return current
        self.rank_end = previous
        if self.rank_end != current:
            self.invalid_rank_end += 1
        return previous

    def is_in_rank_end(self, rank):
        return rank <= self.rank_end

    def is_in_rank_range(self, rank):
        return self.rank_start <= rank <= self.rank_end

    def has_offset(self):
        return self.rank_start > 1

    def _emit(self, kind, row):
        self.emitted.append((kind, row.fields))

    def _emit_rank(self, kind, row, rank):
        if self.output_rank_number:
            self.emitted.append((kind, row.fields + (rank,)))
        else:
            self.emitted.append((kind, row.fields))

    def collect_insert(self, row, rank):
        if self.is_in_rank_range(rank):
            self._emit_rank(INSERT, row, rank)

    def collect_delete(self, row, rank):
        if self.is_in_rank_range(rank):
            self._emit_rank(DELETE, row, rank)

    def collect_update_after(self, row, rank):
        if self.is_in_rank_range(rank):
            self._emit_rank(UPDATE_AFTER, row, rank)

    def collect_update_before(self, row, rank):
        if self.generate_update_before and self.is_in_rank_range(rank):
            self._emit_rank(UPDATE_BEFORE, row, rank)

    def collect_insert_nn(self, row):
        self._emit(INSERT, row)

    def collect_delete_nn(self, row):
        self._emit(DELETE, row)

    def collect_update_after_nn(self, row):
        self._emit(UPDATE_AFTER, row)

    def collect_update_before_nn(self, row):
        if self.generate_update_before:
            self._emit(UPDATE_BEFORE, row)

    def state(self, row):
        pk = row.fields[self.partition_idx]
        if pk not in self.states:
            self.states[pk] = self.new_state()
        return self.states[pk]


class AppendOnlyTopNFunction(AbstractTopNFunction):
    """Insert-only input: heap TopNBuffer (LRU cached) mirrored by MapState data-state-with-append."""

    def new_state(self):
        return {"buffer": TopNBuffer(self.cmp), "data": {}}

    def process_element(self, row):
        st = self.state(row)
        self.init_rank_end(row, row.fields[self.partition_idx])
        buf, data = st["buffer"], st["data"]
        sort_key = self.sort_key(row)
        if buf.check_sort_key_in_buffer_range(sort_key, self.default_top_n_size()):
            buf.put(sort_key, row.copy())
            data[sort_key] = buf.values(sort_key)
            if self.output_rank_number or self.has_offset():
                self.process_element_with_row_number(sort_key, row, st)
            else:
                self.process_element_without_row_number(row, st)

    def process_element_with_row_number(self, sort_key, row, st):
        buf, data = st["buffer"], st["data"]
        entries = buf.entries
        i = 0
        current_rank = 0
        finds_sort_key = False
        current_row = None
        while i < len(entries) and self.is_in_rank_end(current_rank):
            key, records = entries[i]
            if not finds_sort_key and key == sort_key:
                current_rank += len(records)
                current_row = row
                finds_sort_key = True
            elif finds_sort_key:
                for prev_row in records:
                    if not self.is_in_rank_end(current_rank):
                        break
                    self.collect_update_before(prev_row, current_rank)
                    self.collect_update_after(current_row, current_rank)
                    current_row = prev_row
                    current_rank += 1
            else:
                current_rank += len(records)
            i += 1
        if self.is_in_rank_end(current_rank):
            self.collect_insert(current_row, current_rank)
        to_delete = []
        while i < len(entries):
            key = entries[i][0]
            data.pop(key, None)
            to_delete.append(key)
            i += 1
        for key in to_delete:
            buf.remove_all(key)

    def process_element_without_row_number(self, row, st):
        buf, data = st["buffer"], st["data"]
        if buf.current_top_num > self.rank_end:
            last_key, last_list = buf.last_entry()
            last_element = buf.last_element()
            size = len(last_list)
            if size <= 1:
                buf.remove_all(last_key)
                data.pop(last_key, None)
            else:
                buf.remove_last()
                data[last_key] = list(last_list)
            if size == 0 or row == last_element:
                return
            self.collect_delete_nn(last_element)
        self.collect_insert_nn(row)


class UpdatableTopNFunction(AbstractTopNFunction):
    """Updating input (no DELETE / UPDATE_BEFORE): heap buffer of row keys mirrored by data-state-with-update."""

    def new_state(self):
        return {"buffer": TopNBuffer(self.cmp, linked_hash_set=True), "rowKeyMap": {}, "data": {}}

    def row_key(self, row):
        return row.fields[self.row_key_idx]

    def process_element(self, row):
        st = self.state(row)
        self.init_rank_end(row, row.fields[self.partition_idx])
        if self.output_rank_number or self.has_offset():
            self.process_element_with_row_number(row, st)
        else:
            self.process_element_without_row_number(row, st)

    def row_number(self, sort_key, row_key, buf):
        cur_rank = 1
        for cur_key, row_keys in buf.entries:
            if cur_key == sort_key:
                inner_rank = 1
                for rk in row_keys:
                    if rk == row_key:
                        return cur_rank, inner_rank
                    inner_rank += 1
                    cur_rank += 1
            else:
                cur_rank += len(row_keys)
        raise RuntimeError("Failed to find the sortKey, rowkey in the buffer.")

    def update_inner_rank(self, old_sort_key, buf, row_key_map):
        row_keys = buf.values(old_sort_key)
        inner_rank = 1
        for row_key in row_keys:
            r = row_key_map[row_key]
            if r.inner_rank != inner_rank:
                r.inner_rank = inner_rank
                r.dirty = True
            inner_rank += 1

    def process_element_with_row_number(self, row, st):
        buf, row_key_map, data = st["buffer"], st["rowKeyMap"], st["data"]
        sort_key = self.sort_key(row)
        row_key = self.row_key(row)
        if row_key in row_key_map:
            # an updated record which is already in the topN
            old_row = row_key_map[row_key]
            old_sort_key = self.sort_key(old_row.row)
            compare = self.cmp(sort_key, old_sort_key)
            if compare == 0:
                rank, inner_rank = self.row_number(sort_key, row_key, buf)
                row_key_map[row_key] = RankRow(row.copy(), inner_rank, True)
                self.collect_update_before(old_row.row, rank)
                self.collect_update_after(row, rank)
                return
            old_rank, _ = self.row_number(old_sort_key, row_key, buf)
            buf.remove(old_sort_key, row_key)
            size = buf.put(sort_key, row_key)
            row_key_map[row_key] = RankRow(row.copy(), size, True)
            self.update_inner_rank(old_sort_key, buf, row_key_map)
            if compare < 0:
                self.emit_records_with_row_number(sort_key, row, st, old_sort_key, old_row, old_rank)
            else:
                # lenient mode: the sort key got worse, which the strategy guarantees not to happen
                new_rank, _ = self.row_number(sort_key, row_key, buf)
                self.emit_records_with_row_number_ignore_state_error(row, new_rank, old_row, old_rank, st)
        elif buf.check_sort_key_in_buffer_range(sort_key, self.default_top_n_size()):
            # a new record which is in the topN
            size = buf.put(sort_key, row_key)
            row_key_map[row_key] = RankRow(row.copy(), size, True)
            self.emit_records_with_row_number(sort_key, row, st, None, None, -1)

    def emit_records_with_row_number_ignore_state_error(self, new_row, new_rank, old_row, old_rank, st):
        buf, row_key_map = st["buffer"], st["rowKeyMap"]
        current_rank = 0
        self.collect_update_before(old_row.row, old_rank)
        stop = False
        for _, row_keys in buf.entries:
            for row_key in row_keys:
                current_rank += 1
                current_row = row_key_map[row_key].row
                if current_rank == new_rank:
                    stop = True
                    break
                if old_rank <= current_rank:
                    self.collect_update_before(current_row, current_rank + 1)
                    self.collect_update_after(current_row, current_rank)
            if stop:
                break
        self.collect_update_after(new_row, new_rank)

    def emit_records_with_row_number(self, sort_key, input_row, st, old_sort_key, old_row, old_rank):
        buf, row_key_map, data = st["buffer"], st["rowKeyMap"], st["data"]
        entries = buf.entries
        i = 0
        current_rank = 0
        current_row = None
        finds_sort_key = False
        old_row_retracted = False
        while i < len(entries) and self.is_in_rank_end(current_rank):
            cur_sort_key, row_keys = entries[i]
            if not finds_sort_key and cur_sort_key == sort_key:
                current_rank += len(row_keys)
                current_row = input_row
                finds_sort_key = True
            elif finds_sort_key:
                if old_sort_key is None:
                    # this is a new row, emit updates for all rows in the topn
                    for row_key in row_keys:
                        if not self.is_in_rank_end(current_rank):
                            break
                        prev_row = row_key_map[row_key]
                        self.collect_update_before(prev_row.row, current_rank)
                        if current_row is input_row and old_row is not None and not old_row_retracted:
                            self.collect_update_before(old_row.row, old_rank)
                            old_row_retracted = True
                        self.collect_update_after(current_row, current_rank)
                        current_row = prev_row.row
                        current_rank += 1
                else:
                    compare = self.cmp(cur_sort_key, old_sort_key)
                    if compare <= 0:
                        # the rank of the current record is changed
                        for row_key in row_keys:
                            if not current_rank < old_rank:
                                break
                            prev_row = row_key_map[row_key]
                            self.collect_update_before(prev_row.row, current_rank)
                            if current_row is input_row and old_row is not None and not old_row_retracted:
                                self.collect_update_before(old_row.row, old_rank)
                                old_row_retracted = True
                            self.collect_update_after(current_row, current_rank)
                            current_row = prev_row.row
                            current_rank += 1
                    else:
                        break
            else:
                current_rank += len(row_keys)
            i += 1
        if self.is_in_rank_end(current_rank):
            if old_row is None:
                # there is no enough elements in Top-N, emit INSERT for the new record
                self.collect_insert(current_row, current_rank)
            else:
                assert current_rank == old_rank
                if not old_row_retracted:
                    self.collect_update_before(old_row.row, old_rank)
                self.collect_update_after(current_row, current_rank)
            return
        # remove the records which are out of topN
        to_delete = []
        while i < len(entries):
            _, row_keys = entries[i]
            for row_key in row_keys:
                row_key_map.pop(row_key, None)
                data.pop(row_key, None)
            to_delete.append(entries[i][0])
            i += 1
        for key in to_delete:
            buf.remove_all(key)

    def process_element_without_row_number(self, row, st):
        buf, row_key_map, data = st["buffer"], st["rowKeyMap"], st["data"]
        sort_key = self.sort_key(row)
        row_key = self.row_key(row)
        if row_key in row_key_map:
            old_row = row_key_map[row_key]
            old_sort_key = self.sort_key(old_row.row)
            if old_sort_key != sort_key:
                buf.remove(old_sort_key, row_key)
                size = buf.put(sort_key, row_key)
                row_key_map[row_key] = RankRow(row.copy(), size, True)
                self.update_inner_rank(old_sort_key, buf, row_key_map)
            else:
                row_key_map[row_key] = RankRow(row.copy(), old_row.inner_rank, True)
            self.collect_update_before_nn(old_row.row)
            self.collect_update_after_nn(row)
        elif buf.check_sort_key_in_buffer_range(sort_key, self.default_top_n_size()):
            size = buf.put(sort_key, row_key)
            row_key_map[row_key] = RankRow(row.copy(), size, True)
            if buf.current_top_num > self.rank_end:
                last_row_key = buf.remove_last()
                if last_row_key is not None:
                    last_row = row_key_map.pop(last_row_key)
                    data.pop(last_row_key, None)
                    self.collect_delete_nn(last_row.row)
            self.collect_insert_nn(row)

    def snapshot_state(self):
        """CheckpointedFunction.snapshotState: flush dirty rows of every cached key into the MapState."""
        for st in self.states.values():
            for row_key, rank_row in st["rowKeyMap"].items():
                if rank_row.dirty:
                    st["data"][row_key] = (rank_row.row, rank_row.inner_rank)
                    rank_row.dirty = False


class RetractableTopNFunction(AbstractTopNFunction):
    """Any change kind: MapState data-state (sort key -> rows) plus ValueState sorted-map (sort key -> count)."""

    def new_state(self):
        return {"sorted": SortedEntries(self.cmp), "data": {}}

    def process_element(self, row):
        st = self.state(row)
        self.init_rank_end(row, row.fields[self.partition_idx])
        sorted_map, data = st["sorted"], st["data"]
        sort_key = self.sort_key(row)
        is_accumulate = row.kind in (INSERT, UPDATE_AFTER)
        row = row.with_kind(INSERT)  # erase row kind for further state accessing
        if is_accumulate:
            entry = sorted_map.find(sort_key)
            if entry is not None:
                entry[1] += 1
            else:
                sorted_map.entries.insert(sorted_map.index(sort_key), [sort_key, 1])
            if self.output_rank_number or self.has_offset():
                self.emit_records_with_row_number(sorted_map, sort_key, row, st)
            else:
                self.emit_records_without_row_number(sorted_map, sort_key, row, st)
            inputs = data.get(sort_key)
            if inputs is None:
                inputs = []
            inputs.append(row)
            data[sort_key] = inputs
        else:
            if self.output_rank_number or self.has_offset():
                state_removed = self.retract_record_with_row_number(sorted_map, sort_key, row, st)
            else:
                state_removed = self.retract_record_without_row_number(sorted_map, sort_key, row, st)
            entry = sorted_map.find(sort_key)
            if entry is not None:
                count = entry[1] - 1
                if count == 0:
                    sorted_map.entries.remove(entry)
                else:
                    entry[1] = count
            else:
                self.state_staled_error_handle()
            if not state_removed:
                inputs = data.get(sort_key)
                if inputs is not None:
                    for r in inputs:
                        if self.equaliser(r, row):
                            inputs.remove(r)
                            break
                    if not inputs:
                        del data[sort_key]
                    else:
                        data[sort_key] = inputs

    def state_staled_error_handle(self):
        pass  # lenient = true: warning log only

    def emit_records_with_row_number(self, sorted_map, sort_key, input_row, st):
        data = st["data"]
        entries = sorted_map.entries
        i = 0
        current_rank = 0
        current_row = None
        finds_sort_key = False
        while i < len(entries) and self.is_in_rank_end(current_rank):
            key, count = entries[i]
            if not finds_sort_key and key == sort_key:
                current_rank += count
                current_row = input_row
                finds_sort_key = True
            elif finds_sort_key:
                inputs = data.get(key)
                if inputs is None:
                    del entries[i]  # processStateStaled
                    continue
                j = 0
                while j < len(inputs) and self.is_in_rank_end(current_rank):
                    prev_row = inputs[j]
                    self.collect_update_before(prev_row, current_rank)
                    self.collect_update_after(current_row, current_rank)
                    current_row = prev_row
                    current_rank += 1
                    j += 1
            else:
                current_rank += count
            i += 1
        if self.is_in_rank_end(current_rank):
            self.collect_insert(current_row, current_rank)

    def emit_records_without_row_number(self, sorted_map, sort_key, input_row, st):
        data = st["data"]
        entries = sorted_map.entries
        i = 0
        cur_rank = 0
        finds_sort_key = False
        to_collect = None
        to_delete = None
        while i < len(entries) and self.is_in_rank_end(cur_rank):
            key, count = entries[i]
            if not finds_sort_key and key == sort_key:
                cur_rank += count
                if self.is_in_rank_range(cur_rank):
                    to_collect = input_row
                finds_sort_key = True
            elif finds_sort_key:
                inputs = data.get(key)
                if inputs is None:
                    del entries[i]
                    continue
                rank_of_last_record = cur_rank + count
                if self.is_in_rank_end(rank_of_last_record):
                    cur_rank = rank_of_last_record
                else:
                    index = int(self.rank_end - cur_rank)
                    to_delete = inputs[index]
                    break
            else:
                cur_rank += count
            i += 1
        if to_delete is not None:
            self.collect_delete_nn(to_delete)
        if to_collect is not None:
            self.collect_insert_nn(input_row)

    def retract_record_with_row_number(self, sorted_map, sort_key, input_row, st):
        data = st["data"]
        entries = sorted_map.entries
        i = 0
        current_rank = 0
        prev_row = None
        finds_sort_key = False
        while i < len(entries) and self.is_in_rank_end(current_rank):
            key, count = entries[i]
            if not finds_sort_key and key == sort_key:
                inputs = data.get(key)
                if inputs is None:
                    del entries[i]
                    continue
                j = 0
                while j < len(inputs) and self.is_in_rank_end(current_rank):
                    current_row = inputs[j]
                    if not finds_sort_key and self.equaliser(current_row, input_row):
                        prev_row = current_row
                        finds_sort_key = True
                        del inputs[j]
                    else:
                        if finds_sort_key:
                            self.collect_update_before(prev_row, current_rank)
                            self.collect_update_after(current_row, current_rank)
                            prev_row = current_row
                        j += 1
                    current_rank += 1
                if not inputs:
                    del data[key]
                else:
                    data[key] = inputs
            elif finds_sort_key:
                inputs = data.get(key)
                if inputs is None:
                    del entries[i]
                    continue
                j = 0
                while j < len(inputs) and self.is_in_rank_end(current_rank):
                    current_row = inputs[j]
                    self.collect_update_before(prev_row, current_rank)
                    self.collect_update_after(current_row, current_rank)
                    prev_row = current_row
                    current_rank += 1
                    j += 1
            else:
                current_rank += count
            i += 1
        if self.is_in_rank_end(current_rank):
            if not finds_sort_key and prev_row is None:
                self.state_staled_error_handle()
            else:
                self.collect_delete(prev_row, current_rank)
        return finds_sort_key

    def retract_record_without_row_number(self, sorted_map, sort_key, input_row, st):
        data = st["data"]
        entries = sorted_map.entries
        i = 0
        next_rank = 1
        finds_sort_key = False
        while i < len(entries) and self.is_in_rank_end(next_rank):
            key, count = entries[i]
            if not finds_sort_key and key == sort_key:
                inputs = data.get(key)
                if inputs is None:
                    del entries[i]
                    continue
                j = 0
                while j < len(inputs) and self.is_in_rank_end(next_rank):
                    prev_row = inputs[j]
                    if not finds_sort_key and self.equaliser(prev_row, input_row):
                        self.collect_delete(prev_row, next_rank)
                        next_rank -= 1
                        finds_sort_key = True
                        del inputs[j]
                    else:
                        if finds_sort_key and next_rank == self.rank_end:
                            self.collect_insert(prev_row, next_rank)
                        j += 1
                    next_rank += 1
                if not inputs:
                    del data[key]
                else:
                    data[key] = inputs
            elif finds_sort_key:
                rank_of_last_record = next_rank + count - 1
                if rank_of_last_record < self.rank_end:
                    next_rank = rank_of_last_record + 1
                else:
                    index = int(self.rank_end - next_rank)
                    inputs = data.get(key)
                    if inputs is None:
                        del entries[i]
                        continue
                    to_add = inputs[index]
                    self.collect_insert_nn(to_add)
                    break
            else:
                next_rank += count
            i += 1
        return finds_sort_key


class FastTop1Function(AbstractTopNFunction):
    """Top-1: one row per partition key in the heap LRU cache (kvCache), written back to ValueState Top1-Rank-State at checkpoint or eviction."""

    def new_state(self):
        return {"row": None}

    def process_element(self, row):
        st = self.state(row)
        prev_row = st["row"]
        if prev_row is None:
            st["row"] = row.copy()
            if self.output_rank_number:
                self.collect_insert(row, 1)
            else:
                self.collect_insert_nn(row)
            return
        compare = self.cmp(self.sort_key(row), self.sort_key(prev_row))
        if compare < 0:
            st["row"] = row.copy()
            if self.output_rank_number:
                self.collect_update_before(prev_row, 1)
                self.collect_update_after(row, 1)
            else:
                self.collect_update_before_nn(prev_row)
                self.collect_update_after_nn(row)


class AppendOnlyFirstNFunction(AbstractTopNFunction):
    """First-N on processing time: only a counter in ValueState."""

    def new_state(self):
        return {"count": 0}

    def process_element(self, row):
        st = self.state(row)
        self.init_rank_end(row, row.fields[self.partition_idx])
        assert row.kind == INSERT
        current_rank = st["count"]
        if current_rank >= self.rank_end:
            return
        current_rank += 1
        st["count"] = current_rank
        if self.output_rank_number or self.has_offset():
            self.collect_insert(row, current_rank)
        else:
            self.collect_insert_nn(row)


# ----------------------------------------------------------------------------------------
# Self-test: the inputs and the expected changelog are copied from the unit tests of
# flink-table-runtime (TopNFunctionTestBase, UpdatableTopNFunctionTest, RetractableTopNFunctionTest).
# Test row layout: f0 = partition key, f1 = row key, f2 = sort key (ascending).
# ----------------------------------------------------------------------------------------

TEST_KW = dict(cmp=asc, sort_key_idx=2, partition_idx=0, row_key_idx=1,
               equaliser=lambda a, b: a.fields == b.fields)


def run(func, kinds_fields):
    for kind, fields in kinds_fields:
        func.process_element(Row(kind, fields))
    return func.emitted


def parse_expected(lines):
    kind_map = {"I": INSERT, "UB": UPDATE_BEFORE, "UA": UPDATE_AFTER, "D": DELETE}
    out = []
    for line in lines:
        line = line.strip()
        if not line or line.startswith("//"):
            continue
        kind, fields = line.split("(", 1)
        out.append((kind_map[kind], tuple(int(f) if f.lstrip("-").isdigit() else f
                                          for f in fields.rstrip(")").split(", "))))
    return out


def self_test():
    failures = []

    def check(name, func, inputs, expected_lines):
        expected = parse_expected(expected_lines.splitlines())
        actual = run(func, inputs)
        if actual != expected:
            failures.append(name)
            print("FAIL %s\n  expected: %s\n  actual:   %s" % (name, expected, actual))
        else:
            print("ok   %s (%d messages)" % (name, len(actual)))

    i = lambda a, b, c: (INSERT, (a, b, c))
    ua = lambda a, b, c: (UPDATE_AFTER, (a, b, c))
    ub = lambda a, b, c: (UPDATE_BEFORE, (a, b, c))

    # ---- TopNFunctionTestBase.testOutputRankNumberWithConstantRankRange (all 3 functions)
    inputs = [i("book", 1, 12), i("book", 2, 19), i("book", 4, 11), i("book", 5, 11),
              i("fruit", 4, 33), i("fruit", 3, 44), i("fruit", 5, 22)]
    expected = """I(book, 1, 12, 1)
I(book, 2, 19, 2)
UB(book, 1, 12, 1)
UA(book, 4, 11, 1)
UB(book, 2, 19, 2)
UA(book, 1, 12, 2)
UB(book, 1, 12, 2)
UA(book, 5, 11, 2)
I(fruit, 4, 33, 1)
I(fruit, 3, 44, 2)
UB(fruit, 4, 33, 1)
UA(fruit, 5, 22, 1)
UB(fruit, 3, 44, 2)
UA(fruit, 4, 33, 2)"""
    for cls in (AppendOnlyTopNFunction, UpdatableTopNFunction, RetractableTopNFunction):
        check("testOutputRankNumberWithConstantRankRange/" + cls.__name__,
              cls(**TEST_KW, rank_end=2), inputs, expected)

    # ---- TopNFunctionTestBase.testConstantRankRangeWithoutOffset
    inputs_b = [i("book", 1, 12), i("book", 2, 19), i("book", 4, 11),
                i("fruit", 4, 33), i("fruit", 3, 44), i("fruit", 5, 22)]
    expected_b = """I(book, 1, 12)
I(book, 2, 19)
D(book, 2, 19)
I(book, 4, 11)
I(fruit, 4, 33)
I(fruit, 3, 44)
D(fruit, 3, 44)
I(fruit, 5, 22)"""
    for cls in (AppendOnlyTopNFunction, UpdatableTopNFunction, RetractableTopNFunction):
        check("testConstantRankRangeWithoutOffset/" + cls.__name__,
              cls(**TEST_KW, rank_end=2, output_rank_number=False), inputs_b, expected_b)

    # ---- TopNFunctionTestBase.testConstantRankRangeWithOffset (rank range [2,2])
    inputs_c = [i("book", 1, 12), i("book", 2, 19), i("book", 4, 11),
                i("fruit", 4, 33), i("fruit", 3, 44), i("fruit", 5, 22)]
    expected_c = """I(book, 2, 19)
UB(book, 2, 19)
UA(book, 1, 12)
I(fruit, 3, 44)
UB(fruit, 3, 44)
UA(fruit, 4, 33)"""
    for cls in (AppendOnlyTopNFunction, UpdatableTopNFunction, RetractableTopNFunction):
        check("testConstantRankRangeWithOffset/" + cls.__name__,
              cls(**TEST_KW, rank_start=2, rank_end=2, output_rank_number=False), inputs_c, expected_c)

    # ---- TopNFunctionTestBase.testDisableGenerateUpdateBefore
    inputs_d = [i("book", 1, 12), i("book", 2, 19), i("book", 3, 19), i("book", 4, 11), i("book", 5, 11),
                i("fruit", 4, 33), i("fruit", 3, 44), i("fruit", 5, 22)]
    expected_d = """I(book, 1, 12)
I(book, 2, 19)
D(book, 2, 19)
I(book, 4, 11)
D(book, 1, 12)
I(book, 5, 11)
I(fruit, 4, 33)
I(fruit, 3, 44)
D(fruit, 3, 44)
I(fruit, 5, 22)"""
    for cls in (AppendOnlyTopNFunction, UpdatableTopNFunction, RetractableTopNFunction):
        check("testDisableGenerateUpdateBefore/" + cls.__name__,
              cls(**TEST_KW, rank_end=2, generate_update_before=False, output_rank_number=False),
              inputs_d, expected_d)

    # ---- TopNFunctionTestBase.testOutputRankNumberWithVariableRankRange
    inputs_e = [i("book", 2, 12), i("book", 2, 19), i("book", 2, 11),
                i("fruit", 1, 33), i("fruit", 1, 44), i("fruit", 1, 22)]
    expected_e = """I(book, 2, 12, 1)
I(book, 2, 19, 2)
UB(book, 2, 12, 1)
UA(book, 2, 11, 1)
UB(book, 2, 19, 2)
UA(book, 2, 12, 2)
I(fruit, 1, 33, 1)
UB(fruit, 1, 33, 1)
UA(fruit, 1, 22, 1)"""
    for cls in (AppendOnlyTopNFunction, RetractableTopNFunction):
        check("testOutputRankNumberWithVariableRankRange/" + cls.__name__,
              cls(**TEST_KW, rank_end_idx=1), inputs_e, expected_e)

    # ---- AppendOnlyTopNFunctionTest.testVariableRankRange (no row number)
    expected_f = """I(book, 2, 12)
I(book, 2, 19)
D(book, 2, 19)
I(book, 2, 11)
I(fruit, 1, 33)
D(fruit, 1, 33)
I(fruit, 1, 22)"""
    check("AppendOnly.testVariableRankRange",
          AppendOnlyTopNFunction(**TEST_KW, rank_end_idx=1, output_rank_number=False), inputs_e, expected_f)

    # ---- UpdatableTopNFunctionTest.testVariableRankRange (no row number)
    inputs_g = [i("book", 2, 19), ua("book", 2, 18), i("fruit", 1, 44), ua("fruit", 1, 33), ua("fruit", 1, 22)]
    expected_g = """I(book, 2, 19)
UB(book, 2, 19)
UA(book, 2, 18)
I(fruit, 1, 44)
UB(fruit, 1, 44)
UA(fruit, 1, 33)
UB(fruit, 1, 33)
UA(fruit, 1, 22)"""
    check("Updatable.testVariableRankRange",
          UpdatableTopNFunction(**TEST_KW, rank_end_idx=1, output_rank_number=False), inputs_g, expected_g)

    # ---- UpdatableTopNFunctionTest.testOutputRankNumberWithVariableRankRange
    inputs_h = [i("book", 2, 19), ua("book", 2, 12), ua("book", 2, 11),
                i("fruit", 1, 44), ua("fruit", 1, 33), ua("fruit", 1, 22)]
    expected_h = """I(book, 2, 19, 1)
UB(book, 2, 19, 1)
UA(book, 2, 12, 1)
UB(book, 2, 12, 1)
UA(book, 2, 11, 1)
I(fruit, 1, 44, 1)
UB(fruit, 1, 44, 1)
UA(fruit, 1, 33, 1)
UB(fruit, 1, 33, 1)
UA(fruit, 1, 22, 1)"""
    check("Updatable.testOutputRankNumberWithVariableRankRange",
          UpdatableTopNFunction(**TEST_KW, rank_end_idx=1), inputs_h, expected_h)

    # ---- UpdatableTopNFunctionTest.testSortKeyChangesWhenOutputRankNumber
    inputs_u = [i("book", 2, 19), i("book", 3, 16), ua("book", 2, 11), ua("book", 3, 15),
                i("book", 4, 2), ua("book", 2, 1)]
    expected_u = """I(book, 2, 19, 1)
UB(book, 2, 19, 1)
UA(book, 3, 16, 1)
I(book, 2, 19, 2)
UB(book, 3, 16, 1)
UB(book, 2, 19, 2)
UA(book, 2, 11, 1)
UA(book, 3, 16, 2)
UB(book, 3, 16, 2)
UA(book, 3, 15, 2)
UB(book, 2, 11, 1)
UA(book, 4, 2, 1)
UB(book, 3, 15, 2)
UA(book, 2, 11, 2)
UB(book, 4, 2, 1)
UB(book, 2, 11, 2)
UA(book, 2, 1, 1)
UA(book, 4, 2, 2)"""
    check("Updatable.testSortKeyChangesWhenOutputRankNumber",
          UpdatableTopNFunction(**TEST_KW, rank_end=2), inputs_u, expected_u)

    # ---- UpdatableTopNFunctionTest.testSortKeyChangesWhenNotOutputRankNumber
    expected_u2 = """I(book, 2, 19)
I(book, 3, 16)
UB(book, 2, 19)
UA(book, 2, 11)
UB(book, 3, 16)
UA(book, 3, 15)
D(book, 3, 15)
I(book, 4, 2)
UB(book, 2, 11)
UA(book, 2, 1)"""
    check("Updatable.testSortKeyChangesWhenNotOutputRankNumber",
          UpdatableTopNFunction(**TEST_KW, rank_end=2, output_rank_number=False), inputs_u, expected_u2)

    # ---- UpdatableTopNFunctionTest.testSortKeyChangesWhenOutputRankNumberAndNotGenerateUpdateBefore
    expected_u3 = """I(book, 2, 19, 1)
UA(book, 3, 16, 1)
I(book, 2, 19, 2)
UA(book, 2, 11, 1)
UA(book, 3, 16, 2)
UA(book, 3, 15, 2)
UA(book, 4, 2, 1)
UA(book, 2, 11, 2)
UA(book, 2, 1, 1)
UA(book, 4, 2, 2)"""
    check("Updatable.testSortKeyChangesWhenOutputRankNumberAndNotGenerateUpdateBefore",
          UpdatableTopNFunction(**TEST_KW, rank_end=2, generate_update_before=False), inputs_u, expected_u3)

    # ---- RetractableTopNFunctionTest.testProcessRetractMessageWithGenerateUpdateBefore
    inputs_r = [i("book", 1, 12), i("book", 2, 19), i("book", 4, 11), ub("book", 1, 12),
                i("book", 5, 11), i("fruit", 4, 33), i("fruit", 3, 44), i("fruit", 5, 22)]
    expected_r = """I(book, 1, 12, 1)
I(book, 2, 19, 2)
UB(book, 1, 12, 1)
UA(book, 4, 11, 1)
UB(book, 2, 19, 2)
UA(book, 1, 12, 2)
UB(book, 1, 12, 2)
UA(book, 2, 19, 2)
UB(book, 2, 19, 2)
UA(book, 5, 11, 2)
I(fruit, 4, 33, 1)
I(fruit, 3, 44, 2)
UB(fruit, 4, 33, 1)
UA(fruit, 5, 22, 1)
UB(fruit, 3, 44, 2)
UA(fruit, 4, 33, 2)"""
    check("Retractable.testProcessRetractMessageWithGenerateUpdateBefore",
          RetractableTopNFunction(**TEST_KW, rank_end=2), inputs_r, expected_r)

    # ---- RetractableTopNFunctionTest.testProcessRetractMessageWithNotGenerateUpdateBefore
    expected_r2 = """I(book, 1, 12, 1)
I(book, 2, 19, 2)
UA(book, 4, 11, 1)
UA(book, 1, 12, 2)
UA(book, 2, 19, 2)
UA(book, 5, 11, 2)
I(fruit, 4, 33, 1)
I(fruit, 3, 44, 2)
UA(fruit, 5, 22, 1)
UA(fruit, 4, 33, 2)"""
    check("Retractable.testProcessRetractMessageWithNotGenerateUpdateBefore",
          RetractableTopNFunction(**TEST_KW, rank_end=2, generate_update_before=False), inputs_r, expected_r2)

    # ---- RetractableTopNFunctionTest.testConstantRankRangeWithoutOffsetWithoutRowNumber
    expected_r3 = """I(book, 1, 12)
I(book, 2, 19)
D(book, 2, 19)
I(book, 4, 11)
I(fruit, 4, 33)
I(fruit, 3, 44)
D(fruit, 3, 44)
I(fruit, 5, 22)"""
    check("Retractable.testConstantRankRangeWithoutOffsetWithoutRowNumber",
          RetractableTopNFunction(**TEST_KW, rank_end=2, output_rank_number=False), inputs_b, expected_r3)

    # ---- reproducers derived from the Java source (not copied from a unit test): two rows share a
    # sort key and the later one is retracted, so the loop has to scan past the first row
    inputs_s = [i("book", 1, 10), i("book", 2, 10), i("book", 3, 5), ub("book", 2, 10)]
    expected_s = """I(book, 1, 10, 1)
I(book, 2, 10, 2)
UB(book, 2, 10, 2)
UA(book, 3, 5, 2)"""
    check("Retractable.retractTiedRowWithRowNumber",
          RetractableTopNFunction(**dict(TEST_KW, cmp=desc), rank_end=2), inputs_s, expected_s)

    expected_s2 = """I(book, 1, 10)
I(book, 2, 10)
D(book, 2, 10)
I(book, 3, 5)"""
    check("Retractable.retractTiedRowWithoutRowNumber",
          RetractableTopNFunction(**dict(TEST_KW, cmp=desc), rank_end=2, output_rank_number=False),
          inputs_s, expected_s2)

    return len(failures)


# ----------------------------------------------------------------------------------------
# Walkthrough data of the SQL cases (same inputs as verify/RankDemo.java)
# ----------------------------------------------------------------------------------------

def walkthrough(func, inputs, snapshot):
    """inputs: (kind, fields[, source row of the upstream aggregate]). One step per input row."""
    steps = []
    for item in inputs:
        kind, fields = item[0], item[1]
        before = len(func.emitted)
        func.process_element(Row(kind, fields))
        step = {"in": [kind, list(fields)],
                "out": [[k, list(f)] for k, f in func.emitted[before:]],
                "state": snapshot(func)}
        if len(item) > 2:
            step["src"] = list(item[2])
        steps.append(step)
    return steps


def snap_append_only(func):
    """buffer + data-state-with-append of every partition key."""
    out = []
    for pk, st in func.states.items():
        rows = []
        for key, records in st["buffer"].entries:
            for r in records:
                rows.append([key, list(r.fields)])
        state = [[key, [list(r.fields) for r in records]] for key, records in st["data"].items()]
        out.append({"key": pk, "buffer": rows, "dataState": state})
    return out


def snap_updatable(func):
    func.snapshot_state()
    out = []
    for pk, st in func.states.items():
        rows = []
        for key, row_keys in st["buffer"].entries:
            for rk in row_keys:
                rows.append([key, list(st["rowKeyMap"][rk].row.fields)])
        state = [[list(st["data"][rk][0].fields), st["data"][rk][1]] for rk in st["rowKeyMap"]]
        out.append({"key": pk, "buffer": rows, "dataState": state})
    return out


def snap_retract(func):
    out = []
    for pk, st in func.states.items():
        out.append({"key": pk,
                    "sortedMap": [[key, count] for key, count in st["sorted"].entries],
                    "dataState": [[key, [list(r.fields) for r in records]] for key, records in st["data"].items()]})
    return out


def snap_row(func):
    return [{"key": pk, "row": None if st["row"] is None else list(st["row"].fields)}
            for pk, st in func.states.items()]


def snap_count(func):
    return [{"key": pk, "count": st["count"]} for pk, st in func.states.items()]


def recorded(func, steps):
    """One walkthrough case: the function name, its rank end (used to mark evicted rows) and the steps."""
    return {"function": type(func).__name__, "rankEnd": func.rank_end, "steps": steps}


def build_walkthroughs():
    kw = dict(cmp=desc, sort_key_idx=2, partition_idx=0, generate_update_before=True)
    cases = OrderedDict()

    sales = [("book", "b1", 12), ("book", "b2", 19), ("book", "b3", 11), ("book", "b4", 11),
             ("fruit", "f1", 33), ("fruit", "f2", 44), ("fruit", "f3", 22)]
    sales_in = [(INSERT, r) for r in sales]

    func = AppendOnlyTopNFunction(**kw, rank_end=2)
    cases["caseA"] = recorded(func, walkthrough(func, sales_in, snap_append_only))

    func = AppendOnlyTopNFunction(**kw, rank_end=2, output_rank_number=False)
    cases["caseB"] = recorded(func, walkthrough(func, sales_in, snap_append_only))

    # Cases A2 / B2: the same rows arrive in an order that evicts a row from the Top-2
    sales_evict = [("book", "b1", 12), ("book", "b3", 11), ("book", "b2", 19), ("book", "b4", 11),
                   ("fruit", "f1", 33), ("fruit", "f3", 22), ("fruit", "f2", 44)]
    evict_in = [(INSERT, r) for r in sales_evict]
    func = AppendOnlyTopNFunction(**kw, rank_end=2)
    cases["caseA2"] = recorded(func, walkthrough(func, evict_in, snap_append_only))
    func = AppendOnlyTopNFunction(**kw, rank_end=2, output_rank_number=False)
    cases["caseB2"] = recorded(func, walkthrough(func, evict_in, snap_append_only))

    # Case C: the rows the upstream COUNT(*) aggregate feeds into the Rank operator
    clicks = [("book", "b1"), ("book", "b2"), ("book", "b3"), ("book", "b3"), ("book", "b2"), ("book", "b3"),
              ("fruit", "f1"), ("fruit", "f2"), ("fruit", "f1")]
    # the upstream GROUP BY emits +I for a new key and -U / +U (or only +U) afterwards
    def agg_rows(rows, value_of, with_update_before):
        sums, out = {}, []
        for r in rows:
            key = r[:2]
            old = sums.get(key, 0)
            sums[key] = old + value_of(r)
            if old == 0:
                out.append((INSERT, (key[0], key[1], sums[key]), r))
            else:
                if with_update_before:
                    out.append((UPDATE_BEFORE, (key[0], key[1], old), r))
                out.append((UPDATE_AFTER, (key[0], key[1], sums[key]), r))
        return out

    clicks = [("book", "b1"), ("book", "b2"), ("book", "b3"), ("book", "b3"), ("book", "b2"), ("book", "b3"),
              ("fruit", "f1"), ("fruit", "f2"), ("fruit", "f1")]
    func = UpdatableTopNFunction(**kw, rank_end=2, row_key_idx=1, equaliser=lambda a, b: a.fields == b.fields)
    cases["caseC"] = recorded(func,
                      walkthrough(func, agg_rows(clicks, lambda r: 1, False), snap_updatable))

    # Case D: the rows the upstream SUM(amount) aggregate feeds into the Rank operator
    orders = [("book", "b1", 12), ("book", "b2", 19), ("book", "b3", 11), ("book", "b1", 10), ("book", "b2", -10),
              ("fruit", "f1", 33), ("fruit", "f2", 44)]
    func = RetractableTopNFunction(**kw, rank_end=2, equaliser=lambda a, b: a.fields == b.fields)
    cases["caseD"] = recorded(func,
                      walkthrough(func, agg_rows(orders, lambda r: r[2], True), snap_retract))

    func = FastTop1Function(**kw, rank_end=1)
    cases["caseF"] = recorded(func, walkthrough(func, sales_in, snap_row))

    # the processing time of a row is its arrival order, the function never looks at the sort key
    timed = [("book", "b1"), ("book", "b2"), ("book", "b3"),
             ("fruit", "f1"), ("fruit", "f2"), ("fruit", "f3")]
    func = AppendOnlyFirstNFunction(**kw, rank_end=2)
    cases["caseE"] = recorded(func,
                      walkthrough(func, [(INSERT, r) for r in timed], snap_count))
    return cases


def compare_with_demo(cases, demo_output):
    """The walkthrough changelog must be identical to the real Flink 1.19.2 output."""
    text = open(demo_output, encoding="utf-8").read()
    failures = 0
    for name, case in cases.items():
        block = text.split("#### BEGIN %s" % name, 1)[1].split("#### END", 1)[0]
        real = [line for line in block.split("---- OUTPUT", 1)[1].strip().splitlines()]
        simulated = ["%s[%s]" % (k, ", ".join(str(f) for f in fields))
                     for step in case["steps"] for k, fields in step["out"]]
        if real == simulated:
            print("ok   %s matches the real Flink output (%d rows)" % (name, len(real)))
        else:
            failures += 1
            print("FAIL %s\n  real:      %s\n  simulated: %s" % (name, real, simulated))
    return failures


def main():
    failures = self_test()
    cases = build_walkthroughs()
    failures += compare_with_demo(cases, sys.argv[sys.argv.index("--demo") + 1]
                                  if "--demo" in sys.argv else "demo-out/demo-output.txt")
    if "--json" in sys.argv:
        with open("demo-out/walkthrough.json", "w", encoding="utf-8") as f:
            json.dump(cases, f, indent=1, ensure_ascii=False)
        print("wrote demo-out/walkthrough.json")
    print("FAILURES: %d" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
