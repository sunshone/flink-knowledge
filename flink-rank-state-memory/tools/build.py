#!/usr/bin/env python3
"""Generates the diagrams and fills the generated blocks of the pages.

    python3 tools/build.py            # rewrite every marked block of every page
    python3 tools/build.py NAME ...   # redraw only these diagrams

The memory-model diagrams are PlantUML sources in diagrams/*.puml, rendered with builder.uml();
the batch-boundary flow chart is drawn with svgkit. The snippets turn an alias into a link into a
local source tree (the line ranges are read from the source, never typed into the pages by hand):

    s:<alias>      a link into velox / velox4j / gluten / Flink; alias -> (repo, path, lines)
"""
import os
import sys

sys.dont_write_bytecode = True  # leave no __pycache__ in the skill's scripts directory

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.environ.get("SKILL_SCRIPTS",
                                  "/root/gfv/.opencode/skills/flink-operator-html-analysis/scripts"))

from pagebuild import PageBuilder, esc  # noqa: E402
from svgkit import Flow  # noqa: E402

REPOS = os.path.join(os.path.dirname(os.path.dirname(ROOT)), "repos")

V = "velox/"          # velox repository
VS = V + "velox/experimental/stateful/"
VR = VS + "rank/"
VH = VS + "state/heap/"
VST = VS + "state/"
VJ = "velox4j/"
VJC = VJ + "src/main/cpp/main/velox4j/"
VJJ = VJ + "src/main/java/io/github/zhztheplayer/velox4j/"
G = "gluten/gluten-flink/"
GR = G + "runtime/src/main/java/org/apache/gluten/"
GOP = GR + "table/runtime/operators/"
F = "flink/"
FR = F + "flink-table/flink-table-runtime/src/main/java/org/apache/flink/table/runtime/operators/rank/"
FS = F + "flink-runtime/src/main/java/org/apache/flink/runtime/state/"
FRD = F + "flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/"

# alias -> (path relative to its repository, line range): <!--SNIPPET:s:alias-->
# velox is read on branch rank-firstn (ffe5879ed), velox4j on rank-firstn (7d6ebc6). The gluten
# checkout is branch main; StreamExecRank.java differs there from rank-firstn (see gl-cache-size).
ANCHORS = {
    "rank-h-no-checkpoint": (VR + "AbstractTopNRanker.h", "91-93"),
    "rank-h-backend-slot": (VR + "AbstractTopNRanker.h", "125-130"),
    "rank-h-rowptr": (VR + "AbstractTopNRanker.h", "159-184"),
    "rank-h-emitrow": (VR + "AbstractTopNRanker.h", "188-192"),
    "rank-h-lru": (VR + "AbstractTopNRanker.h", "244-249"),
    "rank-h-container": (VR + "AbstractTopNRanker.h", "258-263"),
    "rank-h-members": (VR + "AbstractTopNRanker.h", "263-310"),
    "rank-h-pending": (VR + "AbstractTopNRanker.h", "280-286"),
    "rank-h-keybytes": (VR + "AbstractTopNRanker.h", "301-310"),
    "rank-c-lru": (VR + "AbstractTopNRanker.cpp", "170-175"),
    "rank-c-init": (VR + "AbstractTopNRanker.cpp", "224-233"),
    "rank-c-init-state": (VR + "AbstractTopNRanker.cpp", "235-261"),
    "rank-c-add-input": (VR + "AbstractTopNRanker.cpp", "279-333"),
    "rank-c-row-kinds": (VR + "AbstractTopNRanker.cpp", "282-289"),
    "rank-c-erase-rows": (VR + "AbstractTopNRanker.cpp", "326-330"),
    "rank-c-boundary": (VR + "AbstractTopNRanker.cpp", "321-332"),
    "rank-c-close": (VR + "AbstractTopNRanker.cpp", "335-358"),
    "rank-c-restore": (VR + "AbstractTopNRanker.cpp", "263-277"),
    "rank-c-decode": (VR + "AbstractTopNRanker.cpp", "377-387"),
    "rank-c-store-row": (VR + "AbstractTopNRanker.cpp", "403-413"),
    "rank-c-key-bytes": (VR + "AbstractTopNRanker.cpp", "415-424"),
    "rank-c-emit": (VR + "AbstractTopNRanker.cpp", "448-459"),
    "rank-c-build-emit": (VR + "AbstractTopNRanker.cpp", "461-517"),
    "top1-h-write-through": (VR + "FastTop1Ranker.h", "41-49"),
    "top1-h-entry": (VR + "FastTop1Ranker.h", "76-83"),
    "top1-h-cache": (VR + "FastTop1Ranker.h", "85-87"),
    "top1-h-pin": (VR + "FastTop1Ranker.h", "89-114"),
    "top1-h-members": (VR + "FastTop1Ranker.h", "120-127"),
    "top1-c-register": (VR + "FastTop1Ranker.cpp", "40-55"),
    "top1-c-process-row": (VR + "FastTop1Ranker.cpp", "57-93"),
    "top1-c-first": (VR + "FastTop1Ranker.cpp", "66-73"),
    "top1-c-replace": (VR + "FastTop1Ranker.cpp", "80-92"),
    "top1-c-close": (VR + "FastTop1Ranker.cpp", "95-102"),
    "top1-c-pin": (VR + "FastTop1Ranker.cpp", "104-137"),
    "top1-c-pin-miss": (VR + "FastTop1Ranker.cpp", "113-132"),
    "topn-h-share": (VR + "AppendOnlyTopNRanker.h", "49-56"),
    "topn-h-buffer": (VR + "AppendOnlyTopNRanker.h", "78-84"),
    "topn-h-cache": (VR + "AppendOnlyTopNRanker.h", "157-161"),
    "topn-h-members": (VR + "AppendOnlyTopNRanker.h", "151-161"),
    "topn-c-register": (VR + "AppendOnlyTopNRanker.cpp", "54-67"),
    "topn-c-close": (VR + "AppendOnlyTopNRanker.cpp", "82-89"),
    "topn-c-pin": (VR + "AppendOnlyTopNRanker.cpp", "91-125"),
    "topn-c-replay": (VR + "AppendOnlyTopNRanker.cpp", "100-108"),
    "topn-c-with": (VR + "AppendOnlyTopNRanker.cpp", "127-176"),
    "topn-c-with-store": (VR + "AppendOnlyTopNRanker.cpp", "137-143"),
    "topn-c-truncate-call": (VR + "AppendOnlyTopNRanker.cpp", "168-175"),
    "topn-c-truncate": (VR + "AppendOnlyTopNRanker.cpp", "225-234"),
    "topn-c-rewrite": (VR + "AppendOnlyTopNRanker.cpp", "236-246"),
    "topn-c-without": (VR + "AppendOnlyTopNRanker.cpp", "178-207"),
    "topn-c-check-range": (VR + "AppendOnlyTopNRanker.cpp", "209-223"),
    "topnbuffer-tree": (VR + "TopNBuffer.h", "75-83"),
    "topnbuffer-less": (VR + "TopNBuffer.h", "48-73"),
    "firstn-h-state": (VR + "AppendOnlyFirstNRanker.h", "44-48"),
    "firstn-h-counter": (VR + "AppendOnlyFirstNRanker.h", "78-83"),
    "firstn-c-register": (VR + "AppendOnlyFirstNRanker.cpp", "42-60"),
    "firstn-c-process-row": (VR + "AppendOnlyFirstNRanker.cpp", "62-100"),
    "firstn-c-counter": (VR + "AppendOnlyFirstNRanker.cpp", "68-79"),
    "firstn-c-transient": (VR + "AppendOnlyFirstNRanker.cpp", "81-99"),
    "firstn-c-close": (VR + "AppendOnlyFirstNRanker.cpp", "102-108"),
    "lru-contract": (V + "velox/common/caching/SimpleLRUCache.h", "126-156"),
    "lru-size-est": (V + "velox/common/caching/SimpleLRUCache.h", "147-150"),
    "lru-element": (V + "velox/common/caching/SimpleLRUCache.h", "204-212"),
    "lru-members": (V + "velox/common/caching/SimpleLRUCache.h", "226-236"),
    "lru-dtor": (V + "velox/common/caching/SimpleLRUCache.h", "249-259"),
    "lru-add-internal": (V + "velox/common/caching/SimpleLRUCache.h", "300-334"),
    "lru-pinned-check": (V + "velox/common/caching/SimpleLRUCache.h", "307-316"),
    "lru-new-element": (V + "velox/common/caching/SimpleLRUCache.h", "318-332"),
    "lru-get": (V + "velox/common/caching/SimpleLRUCache.h", "337-355"),
    "lru-release": (V + "velox/common/caching/SimpleLRUCache.h", "358-365"),
    "lru-free": (V + "velox/common/caching/SimpleLRUCache.h", "368-381"),
    "lru-free-entry": (V + "velox/common/caching/SimpleLRUCache.h", "384-395"),
    "bk-ctor": (VH + "HeapKeyedStateBackend.h", "73-94"),
    "bk-reclaim": (VH + "HeapKeyedStateBackend.h", "129-131"),
    "bk-value-factory": (VH + "HeapKeyedStateBackend.h", "219-234"),
    "bk-list-factory": (VH + "HeapKeyedStateBackend.h", "236-252"),
    "bk-snapshot": (VH + "HeapKeyedStateBackend.h", "290-322"),
    "bk-onclose": (VH + "HeapKeyedStateBackend.h", "355-361"),
    "bk-members": (VH + "HeapKeyedStateBackend.h", "494-504"),
    "ks-ctor": (VH + "HeapStateKeySpace.h", "249-320"),
    "ks-hashtable": (VH + "HeapStateKeySpace.h", "284-299"),
    "ks-probe": (VH + "HeapStateKeySpace.h", "323-380"),
    "ks-row-to-distinct": (VH + "HeapStateKeySpace.h", "360-379"),
    "ks-numrows-comment": (VH + "HeapStateKeySpace.h", "404-412"),
    "ks-onentry": (VH + "HeapStateKeySpace.h", "485-500"),
    "ks-advance": (VH + "HeapStateKeySpace.h", "502-521"),
    "ks-erase-key": (VH + "HeapStateKeySpace.h", "532-540"),
    "ks-register-new": (VH + "HeapStateKeySpace.h", "542-554"),
    "ks-refcount": (VH + "HeapStateKeySpace.h", "556-563"),
    "ks-members": (VH + "HeapStateKeySpace.h", "601-616"),
    "ks-scratch": (VH + "HeapStateKeySpace.h", "618-636"),
    "ks-dirty": (VH + "HeapStateKeySpace.h", "638-642"),
    "ks-probe-result": (VST + "StateKeySpace.h", "45-64"),
    "vs-value": (VH + "HeapStateStorage.h", "60-80"),
    "vs-members": (VH + "HeapStateStorage.h", "124-128"),
    "ls-list": (VH + "HeapStateStorage.h", "131-158"),
    "ls-get-or-create": (VH + "HeapStateStorage.h", "231-240"),
    "st-ctor": (VH + "StateTable.h", "37-52"),
    "st-bucket": (VH + "StateTable.h", "103-120"),
    "sm-entry": (VH + "StateMap.h", "53-102"),
    "sm-constants": (VH + "StateMap.h", "116-120"),
    "sm-ctor": (VH + "StateMap.h", "123-148"),
    "sm-get": (VH + "StateMap.h", "157-183"),
    "sm-put": (VH + "StateMap.h", "185-189"),
    "sm-remove": (VH + "StateMap.h", "219-223"),
    "sm-put-entry": (VH + "StateMap.h", "379-408"),
    "sm-add-new": (VH + "StateMap.h", "442-465"),
    "sm-double": (VH + "StateMap.h", "559-587"),
    "kh-handle": (VST + "StateKeyHandle.h", "54-107"),
    "kh-serializer": (VST + "StateKeyHandle.h", "156-181"),
    "ts-erase": (VS + "TypeSerializer.h", "77-84"),
    "tv-value": (VST + "TypedState.h", "123-167"),
    "tv-update": (VST + "TypedState.h", "149-155"),
    "tl-list": (VST + "TypedState.h", "173-217"),
    "tl-get": (VST + "TypedState.h", "188-201"),
    "tl-add": (VST + "TypedState.h", "203-205"),
    "sb-defaults": (VST + "StateBackend.h", "63-76"),
    "sb-create": (VST + "StateBackend.h", "122-127"),
    "sb-create-backend": (VST + "StateBackend.h", "171-187"),
    "reg-clear": (VST + "StateRegistry.h", "103-107"),
    "ns-clone": (VST + "Namespace.h", "121-125"),
    "so-memory-pool": (VS + "StatefulOperator.h", "137-139"),
    "so-owned": (VS + "StatefulOperator.h", "123-127"),
    "so-keyed-backend": (VS + "StatefulOperator.h", "194-204"),
    "so-close": (VS + "StatefulOperator.cpp", "149-169"),
    "so-snapshot": (VS + "StatefulOperator.cpp", "348-366"),
    "task-dtor": (VS + "StatefulTask.cpp", "56-74"),
    "task-init-backend": (VS + "StatefulTask.cpp", "81-102"),
    "task-init-state": (VS + "StatefulTask.cpp", "239-257"),
    "task-finish": (VS + "StatefulTask.cpp", "279-290"),
    "ksel-members": (VS + "KeySelector.h", "145-157"),
    "ksel-probe": (VS + "KeySelector.cpp", "36-62"),
    "rc-ctor2": (V + "velox/exec/RowContainer.h", "261-287"),
    "rc-unlimited": (V + "velox/exec/RowContainer.h", "263"),
    "rc-spill-acc": (V + "velox/exec/RowContainer.h", "42-69"),
    "rc-spill-serialized": (V + "velox/exec/RowContainer.h", "400-405"),
    "rc-newrow-decl": (V + "velox/exec/RowContainer.h", "320-348"),
    "rc-num-rows": (V + "velox/exec/RowContainer.h", "394-395"),
    "rc-bytes": (V + "velox/exec/RowContainer.h", "778-789"),
    "rc-next-free": (V + "velox/exec/RowContainer.h", "909"),
    "rc-next-free-fn": (V + "velox/exec/RowContainer.h", "1016-1018"),
    "rc-members": (V + "velox/exec/RowContainer.h", "1502-1570"),
    "rc-ctor": (V + "velox/exec/RowContainer.cpp", "133-285"),
    "rc-string-alloc": (V + "velox/exec/RowContainer.cpp", "147-149"),
    "rc-min-offset": (V + "velox/exec/RowContainer.cpp", "192-194"),
    "rc-flags": (V + "velox/exec/RowContainer.cpp", "220-235"),
    "rc-rowsize": (V + "velox/exec/RowContainer.cpp", "246-254"),
    "rc-dtor": (V + "velox/exec/RowContainer.cpp", "287-289"),
    "rc-newrow": (V + "velox/exec/RowContainer.cpp", "291-308"),
    "rc-erase-rows": (V + "velox/exec/RowContainer.cpp", "355-366"),
    "rc-free-vw": (V + "velox/exec/RowContainer.cpp", "427-484"),
    "rc-extract-string": (V + "velox/exec/RowContainer.cpp", "835-851"),
    "rc-clear": (V + "velox/exec/RowContainer.cpp", "1017-1040"),
    "rc-estimate": (V + "velox/exec/RowContainer.cpp", "1086-1110"),
    "ap-min-pages": (V + "velox/common/memory/AllocationPool.h", "29"),
    "ap-thresholds": (V + "velox/common/memory/AllocationPool.h", "112-113"),
    "ap-allocate-fixed": (V + "velox/common/memory/AllocationPool.cpp", "51-77"),
    "ap-new-run": (V + "velox/common/memory/AllocationPool.cpp", "92-139"),
    "hsa-min-max": (V + "velox/common/memory/HashStringAllocator.h", "46-51"),
    "hsa-copy-multipart": (V + "velox/common/memory/HashStringAllocator.h", "189-195"),
    "hsa-free-space": (V + "velox/common/memory/HashStringAllocator.h", "294-312"),
    "hsa-unit": (V + "velox/common/memory/HashStringAllocator.h", "350-353"),
    "hsa-free-to-pool": (V + "velox/common/memory/HashStringAllocator.cpp", "155-166"),
    "hsa-free": (V + "velox/common/memory/HashStringAllocator.cpp", "442-487"),
    "hsa-no-inline": (V + "velox/common/memory/HashStringAllocator.cpp", "621-639"),
    "sv-inline": (V + "velox/type/StringView.h", "110-111"),
    "sv-size": (V + "velox/type/StringView.h", "51"),
    "ht-ctor": (V + "velox/exec/HashTable.h", "478-486"),
    "ht-bytes": (V + "velox/exec/HashTable.h", "562-566"),
    "ht-erase": (V + "velox/exec/HashTable.cpp", "2097-2120"),
    "ht-erase-rows": (V + "velox/exec/HashTable.cpp", "2164-2166"),
    "op-pool-ctx": (V + "velox/exec/Operator.h", "62-64"),
    "op-pool": (V + "velox/exec/Operator.h", "390-392"),
    "opctx-ctor": (V + "velox/exec/Operator.cpp", "30-39"),
    "task-add-pool": (V + "velox/exec/Task.cpp", "570-583"),
    "mp-grow": (V + "velox/common/memory/MemoryPool.cpp", "1111-1120"),
    "mp-max": (V + "velox/common/memory/MemoryPool.h", "43"),
    "fv-set": (V + "velox/vector/FlatVector.cpp", "104-120"),
    "bridge-import": (V + "velox/vector/arrow/Bridge.h", "153-161"),
    "v4j-query-pool": (VJC + "query/StatefulQueryExecutor.cc", "47-56"),
    "v4j-init-state": (VJC + "query/StatefulQueryExecutor.cc", "166-177"),
    "v4j-arbitrator": (VJC + "memory/MemoryManager.cc", "52-60"),
    "v4j-grow": (VJC + "memory/MemoryManager.cc", "161-188"),
    "v4j-root-pool": (VJC + "memory/MemoryManager.cc", "254-257"),
    "v4j-queue-members": (VJC + "iterator/BlockingQueue.h", "57-61"),
    "v4j-queue-read": (VJC + "iterator/BlockingQueue.cc", "50-75"),
    "v4j-queue-put": (VJC + "iterator/BlockingQueue.cc", "74-81"),
    "v4j-queue-close": (VJC + "iterator/BlockingQueue.cc", "116-124"),
    "v4j-arrow-import": (VJC + "arrow/Arrow.cc", "60-66"),
    "v4j-import-pool": (VJC + "jni/JniWrapper.cc", "443-448"),
    "v4j-queue-put-jni": (VJC + "jni/StaticJniWrapper.cc", "96-106"),
    "v4j-cppobject": (VJJ + "jni/CppObject.java", "23-24"),
    "v4j-serial-init": (VJJ + "query/SerialTask.java", "114-116"),
    "gl-session-resource": (GOP + "GlutenSessionResource.java", "36-40"),
    "gl-session-close": (GOP + "GlutenSessionResource.java", "42-55"),
    "gl-members": (GOP + "GlutenOneInputOperator.java", "63-72"),
    "gl-init-session": (GOP + "GlutenOneInputOperator.java", "113-152"),
    "gl-process-element": (GOP + "GlutenOneInputOperator.java", "165-181"),
    "gl-drain": (GOP + "GlutenOneInputOperator.java", "212-241"),
    "gl-close": (GOP + "GlutenOneInputOperator.java", "272-305"),
    "gl-snapshot": (GOP + "GlutenOneInputOperator.java", "338-340"),
    "gl-init-native": (GOP + "GlutenOneInputOperator.java", "348-355"),
    "gl-from-row-data": (GR + "vectorized/FlinkRowToVLVectorConvertor.java", "48-67"),
    "gl-to-row-data": (GR + "vectorized/FlinkRowToVLVectorConvertor.java", "69-107"),
    "gl-to-arrow-vector": (GR + "vectorized/FlinkRowToVLVectorConvertor.java", "78"),
    "gl-finally-close": (GR + "vectorized/FlinkRowToVLVectorConvertor.java", "96-105"),
    "gl-output-bridge": (GR + "util/VectorOutputBridge.java", "99-101"),
    "gl-cache-size": (G + "planner/src/main/java/org/apache/flink/table/planner/plan/nodes/exec/stream/StreamExecRank.java", "211"),
    "fl-top1-fields": (FR + "FastTop1Function.java", "60-67"),
    "fl-top1-open": (FR + "FastTop1Function.java", "94-118"),
    "fl-top1-lru": (FR + "FastTop1Function.java", "96"),
    "fl-top1-max-size": (FR + "FastTop1Function.java", "104"),
    "fl-top1-process": (FR + "FastTop1Function.java", "121-160"),
    "fl-top1-copy": (FR + "FastTop1Function.java", "134-135"),
    "fl-top1-copy2": (FR + "FastTop1Function.java", "148-149"),
    "fl-top1-snapshot": (FR + "FastTop1Function.java", "163-168"),
    "fl-top1-removal": (FR + "FastTop1Function.java", "175-195"),
    "fl-topn-fields": (FR + "AppendOnlyTopNFunction.java", "58-69"),
    "fl-topn-open": (FR + "AppendOnlyTopNFunction.java", "95-120"),
    "fl-topn-lru": (FR + "AppendOnlyTopNFunction.java", "98"),
    "fl-topn-process": (FR + "AppendOnlyTopNFunction.java", "122-147"),
    "fl-topn-put": (FR + "AppendOnlyTopNFunction.java", "132-138"),
    "fl-topn-init-heap": (FR + "AppendOnlyTopNFunction.java", "149-170"),
    "fl-topn-with": (FR + "AppendOnlyTopNFunction.java", "172-215"),
    "fl-topn-truncate": (FR + "AppendOnlyTopNFunction.java", "205-214"),
    "fl-topn-without": (FR + "AppendOnlyTopNFunction.java", "217-247"),
    "fl-firstn-process": (FR + "AppendOnlyFirstNFunction.java", "78-97"),
    "fl-firstn-update": (FR + "AppendOnlyFirstNFunction.java", "89-90"),
    "fl-topn-buffer-fields": (FR + "TopNBuffer.java", "40-43"),
    "fl-topn-buffer-put": (FR + "TopNBuffer.java", "59-69"),
    "fl-topn-buffer-putall": (FR + "TopNBuffer.java", "78-85"),
    "fl-default-topn": (FR + "AbstractTopNFunction.java", "62"),
    "fl-default-topn-fn": (FR + "AbstractTopNFunction.java", "189-191"),
    "fl-cache-size-default": (F + "flink-table/flink-table-api-java/src/main/java/org/apache/flink/table/api/config/ExecutionConfigOptions.java", "501-504"),
    "fl-cow-entry": (FS + "heap/CopyOnWriteStateMap.java", "815-848"),
    "fl-cow-put": (FS + "heap/CopyOnWriteStateMap.java", "314-320"),
    "fl-heap-value": (FS + "heap/HeapValueState.java", "70-90"),
    "fl-heap-map-put": (FS + "heap/HeapMapState.java", "95-105"),
    "fl-state-table-field": (FS + "heap/StateTable.java", "77"),
    "fl-state-table-ctor": (FS + "heap/StateTable.java", "96-101"),
    "fl-state-table-put": (FS + "heap/StateTable.java", "143-167"),
    "fl-set-current-key": (FS + "AbstractKeyedStateBackend.java", "246-251"),
    "fl-key-selector": (F + "flink-table/flink-table-runtime/src/main/java/org/apache/flink/table/runtime/keyselector/BinaryRowDataKeySelector.java", "42-50"),
    "fl-rocks-value": (FRD + "RocksDBValueState.java", "79-110"),
    "fl-rocks-members": (FRD + "AbstractRocksDBState.java", "68-74"),
    "fl-rocks-user-key": (FRD + "AbstractRocksDBState.java", "150-154"),
    "fl-rocks-key": (FRD + "AbstractRocksDBState.java", "162-169"),
    "fl-rocks-map-put": (FRD + "RocksDBMapState.java", "133-140"),
    "fl-rocks-composite": (FS + "SerializedCompositeKeyBuilder.java", "184-214"),
    "fl-rocks-composite-userkey": (FS + "SerializedCompositeKeyBuilder.java", "145-154"),
}

builder = PageBuilder(root=ROOT, flink_repo=os.path.join(REPOS, "flink"))
builder._demo = {}  # this project has no probe output: the snippets below read sources, not demo-out/

BLUE, AMBER, GREEN, WHITE, GREY = "#dbeafe", "#fef3c7", "#dcfce7", "#ffffff", "#f1f5f9"


# ========================================================================================
# Diagrams
# ========================================================================================

# The batch boundary of AbstractTopNRanker::addInput (steps 6 and 7): what is released, in which
# order, and which releases are conditional. The fills follow the notation of the memory diagrams:
# blue = operator leaf pool, white = no memory of its own, grey = explanation.
@builder.figure("flow-batch-boundary")
def batch_boundary():
    f = Flow("svg-flow-batch-boundary", "一个输入批的收尾：输出物化与批边界（addInput 的第 6、7 步）")
    cx, rx, w = 340, 860, 380
    y = 76

    def step(key, lines, fill=WHITE, shape="proc", x=cx, width=w):
        nonlocal y
        n = f.node(key, lines, x, y, shape=shape, fill=fill, w=width)
        if x == cx:
            y = n["y"] + n["h"] / 2 + 58
        return n

    step("rows", ["逐行 `processRow` 结束：`emissions_` 里是本批要发出的行，", "`pendingErases_` 里是本批退役的行"], GREY)
    d1 = step("d1", ["`emissions_` 非空？"], shape="decision")
    y += 96  # room for the "yes" box to return to the main line below the decision
    d2 = step("d2", ["`pendingErases_`", "非空？"], shape="decision")
    y += 96
    step("keys", ["`keyBytes_.clear()`", "丢弃本批每个 key 的序列化 key 字符串"])
    step("reclaim", ["`rankBackend_->reclaim()` → `advance()`", "`dirtyRows_` 排序去重，再逐行复核引用计数"])
    d3 = step("d3", ["有引用计数", "仍为 0 的 key 行？"], shape="decision")
    y += 96
    end = step("end", ["批结束"], shape="term", fill=GREY)

    m = f.node("materialize", ["`buildEmitRowVector`：每列新建输出向量，",
                               "把发出行的各列拷贝进去",
                               "（字符串拷进输出向量自己的 string buffer）",
                               "`buildEmitRowKinds`：行种类向量；然后 `pushOutput`"],
               rx, d1["y"], fill=BLUE, w=440)
    e = f.node("erase", ["`container_->eraseRows(pendingErases_)`",
                         "变长数据进 string heap 的空闲链表，",
                         "行本体进容器的空闲链表",
                         "（都不归还 velox 内存池）；",
                         "`pendingErases_.clear()`"],
               rx, d2["y"], fill=BLUE, w=440)
    r = f.node("erasekey", ["`eraseKey(row)`：`hashTable_->erase`",
                            "key 行进 key 行容器的空闲链表"],
               rx, d3["y"], fill=BLUE, w=440)

    # invisible merge points: the "yes" branch of a decision returns to the main line here
    merges = {}
    for i, d in enumerate((d1, d2, d3)):
        merges[i] = f.node("merge%d" % i, [""], cx, d["y"] + d["h"] / 2 + 48, shape="plain")

    f.edge("rows", "d1")
    f.edge("d1", "materialize", "是", a_side="right", b_side="left", dy=-8)
    f.edge("d1", "merge0", "否", dx=14, dy=6)
    f.edge("materialize", "merge0", a_side="bottom", b_side="right")
    f.edge("merge0", "d2")
    f.edge("d2", "erase", "是", a_side="right", b_side="left", dy=-8)
    f.edge("d2", "merge1", "否", dx=14, dy=6)
    f.edge("erase", "merge1", a_side="bottom", b_side="right")
    f.edge("merge1", "keys")
    f.edge("keys", "reclaim")
    f.edge("reclaim", "d3")
    f.edge("d3", "erasekey", "是", a_side="right", b_side="left", dy=-8)
    f.edge("d3", "merge2", "否", dx=14, dy=6)
    f.edge("erasekey", "merge2", a_side="bottom", b_side="right")
    f.edge("merge2", "end")
    f.c.note(20, end["y"] + end["h"] / 2 + 24, ["蓝色：在 operator 叶子池上分配或", "回收的内存；白色：本身不拥有", "内存的步骤。",
                                                 "顺序不能换：先物化输出，", "再擦除行，最后回收 key 行。"], width=290,
             fill="#eff6ff", stroke="#60a5fa")
    return f.render(left=20, right=20)


# Memory-model diagrams, ownership and lifetimes: PlantUML sources in diagrams/*.puml
for name in ("mem-overview-java", "mem-overview-native", "own-operator", "own-state-table",
             "own-key-space", "key-lifecycle",
             "top1-one-key", "top1-multi-key", "top1-replace", "top1-cache-miss",
             "topn-model", "topn-leave-window",
             "firstn-model", "firstn-row",
             "seq-batch", "seq-close",
             "native-heap", "native-rocksdb"):
    builder.uml(name, "diagrams/%s.puml" % name)


# ========================================================================================
# Snippets
# ========================================================================================

@builder.snippet("s")
def source_link(alias, demo):
    path, lines = ANCHORS[alias]
    full = os.path.join(REPOS, path)
    if not os.path.isfile(full):
        raise SystemExit("source link target does not exist: %s" % path)
    text = os.path.basename(path) + (":" + lines if lines else "")
    return '<a class="src" href="%s" title="%s">%s</a>' % (
        os.path.relpath(full, ROOT).replace(os.sep, "/"), esc(path), esc(text))


if __name__ == "__main__":
    sys.exit(0 if builder.build(sys.argv[1:]) else 1)
