#!/usr/bin/env python3
"""Generates the diagrams and fills the generated blocks of the pages.

    python3 tools/build.py            # rewrite every marked block of every page
    python3 tools/build.py NAME ...   # redraw only these diagrams

Diagram definitions come first, then the snippets that turn the run evidence
(demo-out/demo-output.txt, demo-out/walkthrough.json, demo-out/walkthrough-check.txt) into HTML.
"""
import html
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.environ.get("SKILL_SCRIPTS",
                                  "/root/gfv/.opencode/skills/flink-operator-html-analysis/scripts"))

from pagebuild import PageBuilder, FLAG, esc, pre, section_of  # noqa: E402
from svgkit import ClassDiagram, Flow, Sequence, UmlClass, Canvas, frame, row, tree  # noqa: E402,F401
import svgkit  # noqa: E402

P = "flink-table/flink-table-planner/src/main/"
R = "flink-table/flink-table-runtime/src/main/java/org/apache/flink/table/runtime/"
T = "flink-table/flink-table-runtime/src/test/java/org/apache/flink/table/runtime/"

# alias -> (path relative to the Flink repository, line range): <!--SNIPPET:a:alias-->
ANCHORS = {
    "rank-node": (P + "scala/org/apache/flink/table/planner/plan/nodes/calcite/Rank.scala", "64-123"),
    "rank-rule": (P + "scala/org/apache/flink/table/planner/plan/rules/logical/FlinkLogicalRankRule.scala", "39-208"),
    "rank-util": (P + "scala/org/apache/flink/table/planner/plan/utils/RankUtil.scala", "73-139, 342-358"),
    "window-util": (P + "scala/org/apache/flink/table/planner/plan/utils/WindowUtil.scala", "57-81"),
    "window-props": (P + "scala/org/apache/flink/table/planner/plan/metadata/FlinkRelMdWindowProperties.scala", "80-109, 239-255"),
    "wr-rule": (P + "scala/org/apache/flink/table/planner/plan/rules/physical/stream/StreamPhysicalWindowRankRule.scala", "36-83"),
    "spwr": (P + "scala/org/apache/flink/table/planner/plan/nodes/physical/stream/StreamPhysicalWindowRank.scala", "67-108"),
    "sewr": (P + "java/org/apache/flink/table/planner/plan/nodes/exec/stream/StreamExecWindowRank.java", "160-272"),
    "changelog": (P + "scala/org/apache/flink/table/planner/plan/optimize/program/FlinkChangelogModeInferenceProgram.scala", "229-233"),
    "builder": (R + "operators/rank/window/WindowRankOperatorBuilder.java", "126-165"),
    "wrp-open": (R + "operators/rank/window/processors/WindowRankProcessor.java", "105-147"),
    "wrp-process": (R + "operators/rank/window/processors/WindowRankProcessor.java", "149-176"),
    "wrp-fire": (R + "operators/rank/window/processors/WindowRankProcessor.java", "190-229"),
    "wao-shell": (R + "operators/window/tvf/common/WindowAggOperator.java", "132-237"),
    "wao-timer": (R + "operators/window/tvf/common/WindowAggOperator.java", "239-270"),
    "wao-note": (R + "operators/window/tvf/common/WindowAggOperator.java", "90-91"),
    "wao-restore": (R + "operators/window/tvf/common/WindowAggOperator.java", "181-199"),
    "wproc": (R + "operators/window/tvf/common/WindowProcessor.java", "33-97"),
    "rwb": (R + "operators/aggregate/window/buffers/RecordsWindowBuffer.java", "79-124"),
    "tnrc": (R + "operators/rank/window/combines/TopNRecordsCombiner.java", "94-133"),
    "topn": (R + "operators/rank/TopNBuffer.java", "254-270"),
    "timer": (R + "operators/window/tvf/slicing/SlicingWindowTimerServiceImpl.java", "42-46"),
    "fired": (R + "util/TimeWindowUtil.java", "175-183"),
    "heap-timer": ("flink-streaming-java/src/main/java/org/apache/flink/streaming/api/operators/TimerHeapInternalTimer.java", "131-133"),
    "tvf-op": (R + "operators/window/tvf/operator/AlignedWindowTableFunctionOperator.java", "53-70"),
    "unit-test": (T + "operators/rank/window/WindowRankOperatorTest.java", "142-246"),
}

CASE_TITLES = {
    "caseA_tumble_top3": "滚动窗口内每个 auction 的 price 前 3",
    "caseB_tumble_late": "输入含一条迟到记录",
    "caseC_tumble_offset": "只要第 2、3 名",
    "caseD_tumble_no_rownum": "不输出排名列",
    "caseE_hop_top2": "滑动窗口，每个窗口单独取前 2",
    "caseF_cumulate_top2": "累积窗口，每个窗口单独取前 2",
    "caseM_session_top2": "会话窗口内取前 2",
    "caseJ_partition_without_window": "PARTITION BY 不含窗口列",
    "caseP_window_start_only": "PARTITION BY 只含 window_start",
    "caseK_top1_dedup": "Top-1 且按时间排序",
    "caseG_rank_function": "排名函数换成 RANK()",
    "caseH_proctime": "处理时间窗口",
    "caseI_no_rank_end": "没有排名范围的谓词（降序）",
    "caseO_no_rank_end_asc": "没有排名范围的谓词（升序）",
    "caseL_update_input": "输入含更新消息",
    "caseN_batch_top3": "批模式下的同一查询",
}

builder = PageBuilder(root=ROOT, flink_repo=os.environ.get("FLINK_REPO", "/root/gfv/repos/flink"),
                      case_titles=CASE_TITLES)

GREEN, RED, BLUE, AMBER, GREY = "#dcfce7", "#fee2e2", "#dbeafe", "#fef9c3", "#f1f5f9"


# ========================================================================================
# Diagrams
# ========================================================================================

@builder.figure("identify")
def identify():
    f = Flow("svg-identify", "一条窗口 Top-N SQL 会被规划成哪个算子")
    f.node("sql", ["`ROW_NUMBER() OVER (PARTITION BY … ORDER BY …)`", "外层 `WHERE rn <= N`"], 330, 80, shape="term", fill=GREEN)
    f.node("d1", ["外层 WHERE 有", "排名列的范围谓词？"], 330, 200, shape="decision")
    f.node("d2", ["PARTITION BY 同时含", "`window_start` 与 `window_end`？"], 330, 340, shape="decision")
    f.node("d3", ["Top-1、按时间属性排序、", "且不输出排名列？"], 330, 480, shape="decision")
    f.node("d4", ["翻译期校验：`ROW_NUMBER`、", "事件时间、常量范围"], 330, 610)
    f.node("win", ["`WindowAggOperator` + `WindowRankProcessor`", "本文分析的窗口 Top-N"], 330, 730, shape="term", fill=GREEN)
    f.node("over", ["按 Over Aggregate 校验", "降序或按非时间列排序即报错"], 800, 200, fill=GREY)
    f.node("rank", ["普通 `Rank` 算子", "跨窗口维护 Top-N"], 800, 340, fill=GREY)
    f.node("dedup", ["`WindowDeduplicate`"], 800, 480, fill=GREY)
    f.node("err", ["抛出 `TableException`", "`RANK()`、处理时间"], 800, 610, fill=RED)
    f.c.note(1010, 60, ["输入含更新消息时，规划期即报错", "（`FlinkChangelogModeInferenceProgram`）"], fill="#fefce8")
    f.edge("sql", "d1")
    f.edge("d1", "d2", "是", dx=12, dy=5)
    f.edge("d1", "over", "否", a_side="right", b_side="left", dy=-5)
    f.edge("d2", "d3", "是", dx=12, dy=5)
    f.edge("d2", "rank", "否", a_side="right", b_side="left", dy=-5)
    f.edge("d3", "d4", "否", dx=12, dy=5)
    f.edge("d3", "dedup", "是", a_side="right", b_side="left", dy=-5)
    f.edge("d4", "win", "通过", dx=22, dy=5)
    f.edge("d4", "err", "不通过", a_side="right", b_side="left", dy=-5)
    return f.render()


@builder.figure("pipeline")
def pipeline():
    f = Flow("svg-pipeline", "案例 A 的作业：算子链与 WindowRank 算子的内部")
    chain = [("src", ["Source: bid"]), ("wm", ["`WatermarkAssigner`", "`dateTime` − 4 s"]),
             ("tvf", ["`WindowTableFunction`", "TUMBLE 10 s"]), ("calc1", ["Calc", "裁掉不用的列"]),
             ("ex", ["Exchange", "hash(auction)"]), ("wr", ["WindowRank", "rank 1 … 3"]),
             ("calc2", ["Calc"]), ("sink", ["Sink: collect"])]
    xs = [75 + i * 168 for i in range(len(chain))]
    for x, (k, lines) in zip(xs, chain):
        f.node(k, lines, x, 80, fill=GREEN if k == "wr" else "#ffffff")
    for a, b in zip([k for k, _ in chain], [k for k, _ in chain][1:]):
        f.edge(a, b, a_side="right", b_side="left")
    inner = [("op", ["`WindowAggOperator`", "算子外壳"]), ("proc", ["`WindowRankProcessor`", "迟到判断"]),
             ("buf", ["`RecordsWindowBuffer`", "托管内存中的缓冲"]),
             ("comb", ["`TopNRecordsCombiner`", "Top-N 剪枝后写状态"]),
             ("st", ["`MapState window_rank`", "事件时间定时器"]),
             ("fire", ["`fireWindow`", "排序并输出 Top-N"])]
    for x, (k, lines) in zip([130 + i * 215 for i in range(len(inner))], inner):
        f.node(k, lines, x, 290, fill=BLUE if k in ("buf", "st") else "#ffffff")
    f.edge("wr", "op", "内部", a_side="bottom", b_side="top", dashed=True, dy=-5)
    f.edge("op", "proc", a_side="right", b_side="left")
    f.edge("proc", "buf", a_side="right", b_side="left")
    f.edge("buf", "comb", a_side="right", b_side="left")
    f.edge("comb", "st", a_side="right", b_side="left")
    f.edge("st", "fire", a_side="right", b_side="left")
    f.edge("fire", "sink", "输出 +I 行", a_side="top", b_side="bottom", dashed=True, dx=30, dy=5)
    f.c.note(200, 400, ["处理器把每条记录交给缓冲（addElement）；缓冲写满、水位线即将触发窗口、",
                        "checkpoint 之前这三种时机会 flush，由合并器把记录剪枝后写入状态并注册定时器。",
                        "WindowRank 自身不划分窗口，只读取输入行里的 window_end 列。"])
    return f.render()


@builder.figure("planner-classes")
def planner_classes():
    d = ClassDiagram("svg-planner-classes", "规划期类图：从 SQL 到 Transformation")
    rank = d.add(UmlClass("Rank", ["#partitionKey", "#orderKey", "#rankType", "#rankRange", "#outputRankNumber"],
                          ["#deriveRowType()"], kind="abstract"), 330, 46)
    flr = d.add(UmlClass("FlinkLogicalRank", [], ["+explainTerms()", "+copy()"]), 40, 250)
    spwr = d.add(UmlClass("StreamPhysicalWindowRank", ["+windowing: WindowingStrategy"],
                          ["+requireWatermark", "+translateToExecNode()"]), 330, 250)
    sewr = d.add(UmlClass("StreamExecWindowRank",
                          ["-rankType, -partitionSpec", "-sortSpec, -rankRange", "-windowing"],
                          ["+translateToPlanInternal()"]), 700, 250)
    lrule = d.add(UmlClass("FlinkLogicalRankRuleBase", ["operand: Calc(OverAggregate)"], ["+onMatch()"],
                           kind="abstract", fill=svgkit.PALETTE["rule"]), 40, 480)
    prule = d.add(UmlClass("StreamPhysicalWindowRankRule", [], ["+matches()", "+convert()"],
                           fill=svgkit.PALETTE["rule"]), 700, 480)
    was = d.add(UmlClass("WindowAttachedWindowingStrategy", ["-windowStart: int", "-windowEnd: int"], []), 330, 480)
    builder_cls = d.add(UmlClass("WindowRankOperatorBuilder",
                                 ["-rankStart, -rankEnd", "-windowEndIndex, -isEventTime"], ["+build()"],
                                 kind="external"), 1080, 250)
    ws = d.add(UmlClass("WindowingStrategy", ["#window: WindowSpec", "#isRowtime: boolean"],
                        ["+isRowtime()"], kind="abstract"), 330, 700)
    rank_util = d.add(UmlClass("RankUtil", [], ["+extractRankRange()", "+canConvertToDeduplicate()"],
                               fill=svgkit.PALETTE["util"]), 700, 700)
    window_util = d.add(UmlClass("WindowUtil", [], ["+groupingContainsWindowStartEnd()"],
                                 fill=svgkit.PALETTE["util"]), 1080, 700)
    tree(d, rank, [flr, spwr], 215)
    tree(d, ws, [was], 675)
    d.edge(spwr, sewr, kind="create", a="right", b="left", label="生成", dy=-5)
    d.edge(sewr, builder_cls, kind="dep", a="right", b="left", label="build()", dy=-5)
    d.edge(lrule, flr, kind="create", a="top", b="bottom", label="产出", dx=24, dy=-5)
    d.edge(prule, spwr, kind="create", a="top", b="bottom", ta=0.12, tb=0.85, label="产出", dx=30, dy=-5)
    d.edge(prule, rank_util, kind="dep", label="使用", dx=22, dy=-5)
    d.edge(prule, window_util, kind="dep", a="right", b="top", ta=0.7, tb=0.3, label="使用", dx=36, dy=-5)
    d.edge(spwr, was, kind="assoc", label="windowing", dx=34, dy=-5)
    return d.render(1400, 830)


@builder.figure("planner-sequence")
def planner_sequence():
    s = Sequence("svg-planner-sequence", "规划时序：从 SQL 到 window-rank Transformation")
    s.p("opt", "规则引擎", "StreamOptimize")
    s.p("lrule", "LogicalRankRule", "FlinkLogicalRankRuleBase")
    s.p("prule", "WindowRankRule", "StreamPhysicalWindowRankRule")
    s.p("spwr", "物理节点", "StreamPhysicalWindowRank")
    s.p("sewr", "执行节点", "StreamExecWindowRank")
    s.p("bld", "Builder", "WindowRankOperatorBuilder")
    s.self_("opt", "收到 `ROW_NUMBER() OVER (…)` 查询")
    s.self_("opt", "`ProjectToWindowRule` 生成 `FlinkLogicalOverAggregate`")
    s.self_("opt", "Filter 与 Project 合并为 `FlinkLogicalCalc`")
    s.msg("opt", "lrule", "onMatch(Calc, OverAgg)")
    s.self_("lrule", "`RankUtil.extractRankRange()`：`rn <= 3`")
    s.self_("lrule", "得到 `ConstantRankRange(1, 3)`")
    s.self_("lrule", "new `FlinkLogicalRank`，partitionKey 含两个窗口列")
    s.ret("lrule", "opt", "transformTo(FlinkLogicalRank)")
    s.msg("opt", "prule", "matches()")
    s.self_("prule", "`groupingContainsWindowStartEnd()` 为真")
    s.self_("prule", "分区键去掉窗口列，要求 `hash[auction]`")
    s.msg("prule", "spwr", "new …WindowRank(windowing)")
    s.ret("spwr", "opt", "物理节点")
    s.msg("opt", "spwr", "translateToExecNode()")
    s.ret("spwr", "opt", "`StreamExecWindowRank`")
    s.msg("opt", "sewr", "translateToPlanInternal()")
    s.self_("sewr", "校验 ROW_NUMBER、事件时间、常量范围")
    s.msg("sewr", "bld", "builder()…build()")
    s.ret("bld", "sewr", "`WindowAggOperator`")
    s.self_("sewr", "`createOneInputTransformation()`")
    s.ret("sewr", "opt", "OneInputTransformation")
    return s.render()


@builder.figure("runtime-classes")
def runtime_classes():
    d = ClassDiagram("svg-runtime-classes", "运行期类图：WindowAggOperator 外壳与 WindowRankProcessor")
    tso = d.add(UmlClass("TableStreamOperator<OUT>", [], ["+processWatermark()", "+computeMemorySize()"],
                         kind="external"), 40, 46)
    wproc = d.add(UmlClass("WindowProcessor<W>", [], ["+open(ctx)", "+processElement(key, row)",
                          "+advanceProgress()", "+fireWindow(ts, w)", "+clearWindow(ts, w)", "+close()"],
                          kind="interface"), 420, 46)
    wts = d.add(UmlClass("WindowTimerService<W>", [], ["+registerEventTimeWindowTimer(w)"],
                         kind="interface"), 860, 46)
    wao = d.add(UmlClass("WindowAggOperator<K, W>", ["-windowProcessor", "-isEventTime", "-currentWatermark"],
                         ["+open()", "+processElement()", "+processWatermark()", "+onEventTime(timer)",
                          "+prepareSnapshotPreBarrier()"], fill=svgkit.PALETTE["operator"]), 40, 290)
    swp = d.add(UmlClass("SlicingWindowProcessor<W>", ["对齐窗口的标记接口"], [], kind="interface"), 420, 290)
    swts = d.add(UmlClass("SlicingWindowTimerServiceImpl", [], ["+registerEventTimeWindowTimer(w)",
                         "ts = window - 1"], fill=svgkit.PALETTE["operator"]), 860, 290)
    wrp = d.add(UmlClass("WindowRankProcessor", ["-windowBuffer", "-windowState", "-windowTimerService",
                         "-rankStart, -rankEnd", "-windowEndIndex", "-outputRankNumber"],
                         ["+processElement()", "+advanceProgress()", "+prepareCheckpoint()", "+fireWindow()",
                          "+clearWindow()"], fill=svgkit.PALETTE["operator"]), 420, 500)
    wb = d.add(UmlClass("WindowBuffer", [], ["+addElement()", "+advanceProgress()", "+flush()"], kind="interface"), 40, 760)
    rwb = d.add(UmlClass("RecordsWindowBuffer", ["-recordsBuffer", "-minSliceEnd"], [],
                         fill=svgkit.PALETTE["operator"]), 300, 760)
    tnrc = d.add(UmlClass("TopNRecordsCombiner", ["-dataState", "-sortKeyComparator", "-topN"],
                          ["+combine()"], fill=svgkit.PALETTE["operator"]), 600, 760)
    rc = d.add(UmlClass("RecordsCombiner", [], ["+combine(windowKey, records)"], kind="interface"), 900, 760)
    tnb = d.add(UmlClass("TopNBuffer", ["-treeMap: TreeMap", "-currentTopNum"],
                         ["+put()", "+putAll()", "+checkSortKeyInBufferRange()"],
                         fill=svgkit.PALETTE["state"]), 600, 960)
    wms = d.add(UmlClass("WindowMapState<Long, List<Row>>", ["包装 InternalMapState"],
                         ["+get(w, key)", "+put(w, key, list)", "+iterator(w)", "+clear(w)"],
                         fill=svgkit.PALETTE["state"]), 960, 960)
    tree(d, wproc, [swp], 262)
    tree(d, wts, [swts], 262)
    d.edge(wao, tso, kind="ext", a="top", b="bottom", label="extends", dx=36, dy=-5)
    d.edge(wao, wrp, kind="assoc", a="right", b="left", ta=0.75, tb=0.25, label="windowProcessor", dy=-5)
    d.edge(wrp, swp, kind="impl", label="implements", dx=34, dy=-5)
    d.edge(wrp, swts, kind="assoc", a="right", b="left", ta=0.5, tb=0.5, label="windowTimerService", dy=-5)
    d.edge(wrp, rwb, kind="assoc", a="bottom", b="top", ta=0.15, tb=0.7, label="windowBuffer", dx=-10, label_anchor="end")
    d.edge(rwb, wb, kind="impl", label="implements", dx=34, dy=-5)
    d.edge(tnrc, rc, kind="impl", a="right", b="left", label="implements", dy=-5)
    d.edge(rwb, tnrc, kind="assoc", a="right", b="left", label="combineFunction", dy=-5)
    d.edge(tnrc, tnb, kind="create", label="combine() 中创建", dx=58, dy=-5)
    d.edge(tnrc, wms, kind="assoc", a="bottom", b="top", ta=0.85, tb=0.25, label="dataState", dx=44, dy=-5)
    return d.render(1400, 1120)


@builder.figure("runtime-sequence-write")
def runtime_sequence_write():
    s = Sequence("svg-runtime-sequence-write", "运行时序（一）：初始化与写入一条记录")
    s.p("task", "StreamTask", "算子链")
    s.p("op", "WindowAggOperator", "外壳")
    s.p("proc", "WindowRankProcessor", "处理器")
    s.p("buf", "RecordsWindowBuffer", "内存缓冲")
    s.p("st", "MapState window_rank", "keyed 状态")
    s.begin("opt", "open()")
    s.msg("task", "op", "open()")
    s.msg("op", "proc", "open(ctx)")
    s.self_("proc", "编译排序比较器，创建 `window_rank` 的 `WindowMapState`，`new RecordsWindowBuffer`")
    s.ret("op", "task", "opened")
    s.end()
    s.msg("task", "op", "processElement(row)")
    s.msg("op", "proc", "processElement(key, row)")
    s.self_("proc", "`sliceEnd = row.getLong(windowEndIndex)`")
    s.begin("alt", "isWindowFired(sliceEnd, currentProgress)")
    s.self_("proc", "迟到：return true，算子把 `numLateRecordsDropped` 加一")
    s.branch("[else] 窗口尚未触发")
    s.msg("proc", "buf", "addElement(key, sliceEnd, row)")
    s.self_("buf", "更新 `minSliceEnd`，把行追加到 (window_end, key) 分组")
    s.begin("alt", "托管内存已满（EOFException）")
    s.msg("buf", "st", "flush()：各分组交给 `TopNRecordsCombiner.combine()`")
    s.end()
    s.ret("buf", "proc", "done")
    s.end()
    s.ret("proc", "op", "false（未丢弃）")
    return s.render()


@builder.figure("runtime-sequence-fire")
def runtime_sequence_fire():
    s = Sequence("svg-runtime-sequence-fire", "运行时序（二）：水位线到达、窗口触发与状态清理")
    s.p("op", "WindowAggOperator", "外壳")
    s.p("proc", "WindowRankProcessor", "处理器")
    s.p("buf", "RecordsWindowBuffer", "内存缓冲")
    s.p("comb", "TopNRecordsCombiner", "合并器")
    s.p("st", "MapState + 定时器", "keyed 状态")
    s.msg("op", "proc", "processWatermark(mark)：`advanceProgress(mark)`")
    s.self_("proc", "`currentProgress = mark`")
    s.msg("proc", "buf", "advanceProgress(currentProgress)")
    s.begin("alt", "isWindowFired(minSliceEnd, progress)：有窗口要触发了")
    s.begin("loop", "缓冲里的每个 (window_end, key)")
    s.msg("buf", "comb", "combine(windowKey, records)")
    s.self_("comb", "记录装入 `TopNBuffer`，`checkSortKeyInBufferRange(sortKey, rankEnd)` 剪枝")
    s.msg("comb", "st", "按排序键追加到 `window_rank`")
    s.msg("comb", "st", "registerEventTimeWindowTimer(window_end)，时间戳 window_end − 1")
    s.end()
    s.ret("buf", "proc", "缓冲清空")
    s.end()
    s.self_("op", "super.processWatermark(mark)：定时器服务触发所有时间戳 ≤ 水位线的定时器")
    s.begin("loop", "每个到期定时器 (key, window_end)")
    s.self_("op", "setCurrentKey(timer.key)")
    s.msg("op", "proc", "fireWindow(timerTimestamp, window)")
    s.msg("proc", "st", "iterator(windowEnd)")
    s.self_("proc", "装进 `TopNBuffer`（再剪枝一次），按序给记录编号 1, 2, …")
    s.msg("proc", "op", "ctx.output(输入行 + rownum)，RowKind = INSERT")
    s.msg("op", "proc", "clearWindow(timerTimestamp, window)")
    s.msg("proc", "st", "clear(windowEnd)")
    s.end()
    return s.render()


@builder.figure("runtime-sequence-checkpoint")
def runtime_sequence_checkpoint():
    s = Sequence("svg-runtime-sequence-checkpoint", "运行时时序（三）：checkpoint 与恢复")
    s.p("jm", "CheckpointCoordinator", "作业管理器")
    s.p("op", "WindowAggOperator", "外壳")
    s.p("proc", "WindowRankProcessor", "处理器")
    s.p("buf", "RecordsWindowBuffer", "内存缓冲")
    s.p("snap", "状态快照", "keyed / operator 状态")
    s.begin("opt", "checkpoint")
    s.msg("jm", "op", "triggerCheckpoint → prepareSnapshotPreBarrier(id)")
    s.msg("op", "proc", "prepareCheckpoint()")
    s.msg("proc", "buf", "flush()")
    s.msg("buf", "snap", "combine()：缓冲中的记录写入 `window_rank`")
    s.msg("jm", "op", "snapshotState(context)")
    s.self_("op", "`watermarkState.update([currentWatermark])`（operator 状态，union）")
    s.msg("op", "snap", "keyed 状态与定时器随快照持久化")
    s.end()
    s.begin("opt", "failover 之后恢复")
    s.msg("jm", "op", "initializeState(context)")
    s.self_("op", "`currentWatermark` = union 状态中各 subtask 水位线的最小值")
    s.msg("jm", "op", "open()")
    s.self_("op", "定时器服务从快照恢复；内存缓冲为空")
    s.msg("op", "proc", "open(ctx)，initializeWatermark(currentWatermark)")
    s.ret("op", "jm", "未触发的窗口留在 `window_rank` 中，水位线再次到达时照常输出")
    s.end()
    return s.render()


@builder.figure("state-model")
def state_model():
    f = Flow("svg-state-model", "WindowRank 的四处数据及其流向")
    f.node("row", ["到达 WindowRank 的输入行", "(auction, bidder, price, …, window_end)"], 190, 80, shape="term", fill=GREEN)
    f.node("buf", ["内存缓冲 `RecordsWindowBuffer`", "`WindowBytesMultiMap`", "Map<(window_end, key), 行列表>"], 190, 240, fill=BLUE)
    f.node("st", ["keyed 状态 `MapState window_rank`", "key = auction", "namespace = window_end", "map key = price，value = 行列表"], 600, 240, fill=svgkit.PALETTE["state"])
    f.node("timer", ["事件时间定时器", "namespace = window_end", "时间戳 = window_end − 1"], 1010, 240, fill=svgkit.PALETTE["state"])
    f.node("tnb", ["`TopNBuffer`（仅 fireWindow 期间）", "TreeMap，按 price 降序"], 600, 450, fill=BLUE)
    f.node("out", ["输出行：输入行 + rownum", "只含 +I"], 1010, 450, shape="term", fill=GREEN)
    f.node("wm", ["operator 状态 `watermark`", "恢复时取各 subtask 的最小值"], 190, 450, fill=GREY)
    f.edge("row", "buf", "processElement（窗口未触发）", dy=-5)
    f.edge("buf", "st", "flush → combine", a_side="right", b_side="left", dy=-5)
    f.edge("st", "timer", "combine 时注册", a_side="right", b_side="left", dy=-5)
    f.edge("st", "tnb", "fireWindow：iterator(windowEnd)", dx=60, dy=-5)
    f.edge("tnb", "out", "按序输出 Top-N", a_side="right", b_side="left", dy=-5)
    f.edge("timer", "out", "水位线 ≥ 时间戳时触发", a_side="bottom", b_side="top", dy=-5)
    f.c.note(820, 580, ["同一个 (auction, window_end) 输出完毕后，", "`clearWindow` 立即清除它的状态与定时器。"])
    return f.render()


@builder.figure("prune-flow")
def prune_flow():
    f = Flow("svg-prune-flow", "Top-N 剪枝：TopNBuffer.checkSortKeyInBufferRange(sortKey, topNum)")
    f.node("in", ["一条待加入的记录", "排序键 sortKey"], 300, 70, shape="term", fill=GREEN)
    f.node("d1", ["缓冲为空？"], 300, 185, shape="decision")
    f.node("d2", ["sortKey 优于缓冲中", "最差的排序键？"], 300, 320, shape="decision")
    f.node("d3", ["缓冲中的记录数", "小于 topNum？"], 300, 455, shape="decision")
    f.node("yes", ["接收：放进缓冲"], 760, 185, fill=GREEN)
    f.node("no", ["放弃：本批中不保留"], 760, 455, fill=RED)
    f.edge("in", "d1")
    f.edge("d1", "d2", "否", dx=12, dy=5)
    f.edge("d1", "yes", "是", a_side="right", b_side="left", dy=-5)
    f.edge("d2", "yes", "是", a_side="right", b_side="left", dy=-5)
    f.edge("d2", "d3", "否", dx=12, dy=5)
    f.edge("d3", "yes", "是", a_side="right", b_side="left", dy=-5)
    f.edge("d3", "no", "否", a_side="right", b_side="left", dy=-5)
    f.c.note(560, 540, ["与最差排序键并列的记录按第 3 条判断：排序键相同的记录互相之间不算更优，",
                        "只有记录数还没到 topNum 时才收下。因此并列多时，状态里的记录数会超过 N。"])
    return f.render()


@builder.figure("case-timeline")
def case_timeline():
    c = Canvas("svg-case-timeline", "案例 A 的输入与两个窗口：每个 auction 取 price 前 3")
    x0, k = 130, 52.0
    xt = lambda sec: x0 + sec * k
    c.rect(xt(0), 70, xt(10) - xt(0), 300, fill="#eff6ff", stroke="#93c5fd", container=False)
    c.rect(xt(10), 70, xt(20) - xt(10), 300, fill="#f0fdf4", stroke="#86efac", container=False)
    c.text(xt(5), 92, "窗口 [10:00:00, 10:00:10)", "h", "middle")
    c.text(xt(15), 92, "窗口 [10:00:10, 10:00:20)", "h", "middle")
    lanes = {1007: 185, 2001: 295}
    for a, y in lanes.items():
        c.text(118, y + 4, "auction %d" % a, "c", "end", bold=True)
        c.line(x0, y, xt(20), y, stroke="#cbd5e1", sw=1)
    rows = [(1007, 1, 80, 0, 0), (1007, 3, 120, 1, 0), (1007, 4, 95, 3, 20), (1007, 6, 60, 0, 0),
            (1007, 8, 120, 2, 0), (1007, 9, 75, 0, 0), (2001, 2, 300, 1, 0), (2001, 5, 10, 2, 0),
            (1007, 12, 45, 2, 0), (1007, 14, 50, 1, 0), (1007, 16, 30, 3, 0), (2001, 13, 20, 1, 0)]
    c.line(xt(14), 62, xt(14), 372, stroke="#dc2626", sw=1.5, dash="6 4")
    for a, sec, price, rank, dy in rows:
        x, y = xt(sec), lanes[a]
        if rank:
            c.rect(x - 13, y - 13, 26, 26, fill="#16a34a", stroke="#15803d", sw=1.5, rx=13, container=False)
            c.text(x, y + 4, str(rank), "h", "middle", fill="#ffffff")
            c.text(x, y + 30 + dy, "price=%d" % price, "c", "middle", fill="#15803d")
        else:
            c.rect(x - 9, y - 9, 18, 18, fill="#ffffff", stroke="#94a3b8", sw=1.5, rx=9, container=False)
            c.text(x, y - 18, "price=%d" % price, "c", "middle", fill="#64748b")
    c.text(xt(14), 56, "10:00:14 的记录使水位线到达 10:00:10，窗口 1 触发", "h", "middle", fill="#dc2626")
    c.line(x0, 380, xt(20), 380, stroke="#475569", sw=1.3)
    for sec in (0, 5, 10, 15, 20):
        c.line(xt(sec), 376, xt(sec), 384, stroke="#475569", sw=1.3)
        c.text(xt(sec), 400, "10:00:%02d" % sec, "c", "middle", fill="#64748b")
    c.text(x0, 428, "绿色圆：进入前 3 的记录，圆内数字是 rownum；灰色圆：被淘汰的记录", "s")
    c.text(xt(15), 428, "输入结束时的 MAX_WATERMARK 触发窗口 2", "s", "middle", fill="#15803d")
    return c.render(1230, 445)


# ========================================================================================
# Snippets built from the evidence
# ========================================================================================

@builder.snippet("a")
def anchor(arg, demo):
    path, lines = ANCHORS[arg]
    return builder.snippet_html("src:%s:%s" % (path, lines))


@builder.snippet("wsteps")
def wsteps(arg, demo):
    """Static table of one walkthrough case: the same data as the interactive stepper."""
    case = json.load(open(os.path.join(ROOT, "demo-out", "walkthrough.json"), encoding="utf-8"))[arg]
    rows = []
    for i, st in enumerate(case["steps"]):
        kind = st["in"][0]
        shown = {"ROW": "行", "WM": "水位线", "CKPT": "checkpoint"}[kind]
        detail = ", ".join(str(v) for v in st["in"][1]) if kind == "ROW" else (st["in"][1] if kind == "WM" else "开始")
        buf = "<br>".join("%s / 窗口 %s：%s" % (b[0], b[1], "，".join("(%s, %s)" % tuple(r) for r in b[2]))
                          for b in st["buffer"]) or "空"
        state = "<br>".join("%s / 窗口 %s：%s" % (s[0], s[1], "，".join(
            "price %s → %s" % (e[0], "，".join("(%s, %s)" % tuple(r) for r in e[1])) for e in s[2]))
            for s in st["state"]) or "空"
        timers = "<br>".join("%s（%s / 窗口 %s）" % tuple(t) for t in st["timers"]) or "无"
        out = "<br>".join('%s %s' % (('<span class="flag %s">%s</span>' % (FLAG[m[0]], m[0])),
                                     ", ".join(str(v) for v in m[1])) for m in st["out"]) or "无"
        late = '<span class="muted">，迟到丢弃 %d 条</span>' % st["late"] if st["late"] else ""
        rows.append("<tr><td>%d</td><td>%s %s%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>" % (
            i + 1, shown, esc(detail), late, buf, state, timers, out))
    return ("<table class=\"grid steps\"><thead><tr><th>步</th><th>输入</th><th>内存缓冲</th>"
            "<th>keyed 状态 window_rank</th><th>定时器</th><th>输出</th></tr></thead><tbody>%s</tbody></table>"
            % "".join(rows))


@builder.snippet("wcheck")
def wcheck(arg, demo):
    """Result of the three checks, read from demo-out/walkthrough-check.txt."""
    text = open(os.path.join(ROOT, "demo-out", "walkthrough-check.txt"), encoding="utf-8").read()
    heads = ["== 1.", "== 2.", "== 3."]
    titles = ["Flink 单元测试的期望输出", "真实作业的输出", "原版 WindowRankProcessor 的内部状态"]
    blocks = re_split(text, heads)
    out = ["<table class=\"grid\"><thead><tr><th>核对层</th><th>对照对象</th><th>通过的比对</th><th>失败</th></tr></thead><tbody>"]
    for i, (title, block) in enumerate(zip(titles, blocks)):
        lines = block.splitlines()
        ok = len([l for l in lines if l.startswith("ok")])
        fail = len([l for l in lines if l.startswith("FAIL ")])
        out.append("<tr><td>第 %d 层</td><td>%s</td><td>%d</td><td>%d</td></tr>" % (i + 1, title, ok, fail))
    out.append("</tbody></table>")
    tail = [l for l in text.splitlines() if l.startswith("FAILURES")]
    out.append("<p>完整比对记录见 <code>demo-out/walkthrough-check.txt</code>（%s）。</p>" % (tail[0] if tail else ""))
    return "\n".join(out)


def re_split(text, heads):
    idx = [text.index(h) for h in heads] + [len(text)]
    return [text[idx[i]:idx[i + 1]] for i in range(len(heads))]


def case_result(case):
    """One line per case: which operator the SQL became (or the error)."""
    if "ERROR" in case:
        first = case["ERROR"].splitlines()[0]
        return '<span class="flag k-d">报错</span> %s' % esc(first.split(": ", 1)[-1][:150])
    plan = section_of(case.get("PLAN", ""), "Optimized Physical Plan")
    for key, name in (("WindowRank(", "WindowRank"), ("WindowDeduplicate(", "WindowDeduplicate"),
                      ("OverAggregate(", "OverAggregate（批模式）"), ("Rank(", "Rank")):
        if "\n+- " + key in "\n" + plan or plan.startswith(key):
            flag = '<span class="flag %s">%s</span>' % ("k-i" if name == "WindowRank" else "k-ub", name)
            break
    else:
        flag = '<span class="muted">其它</span>'
    rows = len([l for l in case.get("OUTPUT", "").splitlines() if l.strip()])
    kinds = "".join('<span class="flag %s">%s</span>' % (FLAG[k], k) for k in
                    sorted({l[:2] for l in case.get("OUTPUT", "").splitlines() if l[:2] in FLAG}))
    return "%s 输出 %d 行 %s" % (flag, rows, kinds)


@builder.snippet("case-table")
def case_table(arg, demo):
    out = ["<table class=\"grid\"><thead><tr><th>案例</th><th>查询意图</th><th>结果</th></tr></thead><tbody>"]
    for name in demo["__order__"]:
        out.append("<tr><td><code>%s</code></td><td>%s</td><td>%s</td></tr>" % (
            name, esc(CASE_TITLES.get(name, name)), case_result(demo[name])))
    out.append("</tbody></table>")
    return "\n".join(out)


if __name__ == "__main__":
    sys.exit(0 if builder.build(sys.argv[1:]) else 1)
