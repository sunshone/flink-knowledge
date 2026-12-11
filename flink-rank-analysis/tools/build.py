#!/usr/bin/env python3
"""Generates every SVG diagram of this project and injects them into the HTML pages.

    python3 tools/build.py            # regenerate all <!--DIAGRAM:name--> and <!--DATA:name--> blocks

The prose of the pages is hand written; only the marked blocks are overwritten. The
same SVG is also written to diagrams/<name>.svg so that it can be opened on its own.
"""

import json
import math
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from svgkit import (Canvas, Flow, Sequence, UmlClass, overlap, package, route, uml_edge,  # noqa: E402
                    text_width, LINE, MUTED, PALETTE)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIGURES = {}


def figure(name):
    def register(fn):
        FIGURES[name] = fn
        return fn
    return register


# ----------------------------------------------------------------------------------------
# flow charts
# ----------------------------------------------------------------------------------------

def stack_vertical(nodes, top, gap):
    y = top
    for n in nodes:
        n["y"] = y + n["h"] / 2
        y = n["y"] + n["h"] / 2 + gap
    return y


@figure("planner-pipeline")
def fig_planner_pipeline():
    f = Flow("svg-planner-pipeline", "Flink SQL Top-N：从 SQL 文本到 Rank 算子的规划流程（流模式）")
    cx, w = 455, 870
    spec = [
        ("sql", "proc", "SQL 文本（Top-N 模式）", [
            "`SELECT ..., ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM t`",
            "`SELECT ... FROM (...) t WHERE rn <= N`"], "#eef2ff"),
        ("parse", "proc", "① 解析与校验（Calcite）", [
            "`SqlParser.parse(sql)` 得到 SqlNode，`validate` 后由 `SqlToRelConverter` 转为 RelNode",
            "`LogicalProject(row_num=[ROW_NUMBER() OVER ...])` + `LogicalFilter(condition=[<=($3, N)])`"], None),
        ("window", "proc", "② 窗口改写（ProjectToWindowRule）", [
            "Project 里的 OVER 调用下推为 `FlinkLogicalOverAggregate`，过滤条件留在上方的 `FlinkLogicalCalc`"], None),
        ("rank", "proc", "③ FlinkLogicalRankRule（LOGICAL_REWRITE）", [
            "`RankUtil.extractRankRange()` 从过滤条件提取 `ConstantRankRange(1, N)`",
            "输出 `FlinkLogicalRank(partitionBy, orderBy, rankType, rankRange, outputRankNumber)`"], "#fefce8"),
        ("rewrite", "proc", "④ 逻辑优化", [
            "`CalcRankTransposeRule` 下推投影做列裁剪",
            "`ConstantRankNumberColumnRemoveRule` / `RedundantRankNumberColumnRemoveRule` 决定是否输出序号列"], None),
        ("dedup", "decision", None, ["按时间属性排序，且 Top-1，且不输出序号？"], None),
        ("phys", "proc", "⑤ 物理计划（PHYSICAL_OPT_RULES）", [
            "`StreamPhysicalRankRule` 生成 `StreamPhysicalRank(strategy=UndefinedStrategy)`",
            "输入按 partition key `HASH` 重分区（无分区键时为 `SINGLETON`）"], None),
        ("strategy", "proc", "⑥ 推断处理策略（FlinkChangelogModeInferenceProgram）", [
            "`RankProcessStrategy.analyzeRankProcessStrategies(rank, partitionKey, orderKey)`",
            "依据输入 changelog、upsert key、排序字段单调性得到 AppendFast / UpdateFast / Retract"], "#fefce8"),
        ("exec", "proc", "⑦ 生成 ExecNode", [
            "`StreamPhysicalRank.translateToExecNode()` 生成 `StreamExecRank`（JSON 节点 `stream-exec-rank`）",
            "字段：rankType, partition, orderBy, rankRange, rankStrategy, outputRowNumber, generateUpdateBefore"], None),
        ("trans", "proc", "⑧ 翻译为 Transformation", [
            "`StreamExecRank.translateToPlanInternal()`：生成排序键比较器，按策略选择 TopNFunction",
            "`KeyedProcessOperator` + `OneInputTransformation`（算子名 `Rank`，state key 为 partition key）"], "#fefce8"),
        ("run", "proc", "运行", [
            "每个分区只保存 Top-N，向下游输出 +I / -U / +U / -D 变更流"], "#ecfdf5"),
    ]
    nodes = {}
    for key, shape, title, lines, fill in spec:
        kw = {"title": title} if title else {}
        nodes[key] = f.node(key, lines, cx, 0, shape=shape, fill=fill or "#ffffff", w=w, **kw)
    order = ["sql", "parse", "window", "rank", "rewrite", "dedup", "phys", "strategy", "exec", "trans", "run"]
    end = stack_vertical([nodes[k] for k in order], 54, 30)
    for a, b in zip(order, order[1:]):
        f.edge(a, b, "否" if a == "dedup" else None, dy=-4)
    dedup_yes = f.node("dedup_yes", ["`StreamPhysicalDeduplicateRule` 先匹配：改写成去重算子，", "不再生成 Rank 节点"],
                       1105, nodes["dedup"]["y"], shape="proc", fill="#f1f5f9")
    f.edge("dedup", "dedup_yes", "是", a_side="right", b_side="left", dy=-5)
    c = f.c
    ny = nodes["rank"]["y"]
    c.note(905, ny - 34, ["匹配条件",
                          "单个窗口分组，单个排名函数",
                          "窗口帧为 `RANGE BETWEEN UNBOUNDED`",
                          "`PRECEDING AND CURRENT ROW`",
                          "过滤条件能提取出 RankRange"], size=11.5)
    ny = nodes["strategy"]["y"]
    c.note(905, ny - 34, ["实跑对照",
                          "`COUNT(*) DESC` → UpdateFastStrategy",
                          "`SUM(amount) DESC` → RetractStrategy",
                          "insert-only 源 → AppendFastStrategy"], size=11.5)
    ny = nodes["exec"]["y"]
    c.note(905, ny - 34, ["批模式走另一条路",
                          "`BatchPhysicalRankRule` 只匹配 RANK",
                          "`BatchExecRank` → `RankOperator`"], size=11.5)
    ny = nodes["trans"]["y"]
    c.note(905, ny - 34, ["流模式只接受 ROW_NUMBER",
                          "RANK / DENSE_RANK 在这一步",
                          "抛出 TableException"], size=11.5)
    f.width = 1330
    return f.render(left=20, right=20)


@figure("strategy-inference")
def fig_strategy_inference():
    f = Flow("svg-strategy-inference", "RankProcessStrategy.analyzeRankProcessStrategies：处理策略的推断")
    start = f.node("start", ["输入节点及其 `partitionKey`、`orderKey`"], 185, 78, shape="term", fill="#eef2ff")
    d1 = f.node("d1", ["输入仅含 INSERT？", "`inputInsertOnly(rank)`"], 560, 78, shape="decision", w=330)
    d2 = f.node("d2", ["upsert key 包含 partition key？", "`getUpsertKeysInKeyGroupRange`"], 950, 78,
                shape="decision", w=370)
    d3 = f.node("d3", ["排序字段单调？", "ASC + 递减 / DESC + 递增", "或 CONSTANT"], 1345, 78,
                shape="decision", w=330)
    r1 = f.node("r1", ["`AppendFastStrategy`"], 560, 270, fill="#dcfce7")
    r2 = f.node("r2", ["`RetractStrategy`"], 950, 270, fill="#fee2e2")
    r3 = f.node("r3", ["`UpdateFastStrategy[primaryKeys]`", "其后依次尝试 `RetractStrategy`"], 1345, 270, fill="#fef9c3")
    r4 = f.node("r4", ["`RetractStrategy`"], 1345, 430, fill="#fee2e2")
    f.edge("start", "d1", a_side="right", b_side="left")
    f.edge("d1", "d2", "否", a_side="right", b_side="left", dy=-5, tlabel=0.5)
    f.edge("d2", "d3", "是", a_side="right", b_side="left", dy=-5)
    f.edge("d1", "r1", "是", a_side="bottom", b_side="top", dx=12, dy=5)
    f.edge("d2", "r2", "否", a_side="bottom", b_side="top", dx=12, dy=5)
    f.edge("d3", "r3", "是", a_side="bottom", b_side="top", dx=12, dy=5)
    f.edge("d3", "r4", "否", a_side="bottom", b_side="top", dx=12, dy=5)
    f.c.note(330, 330, ["`FlinkChangelogModeInferenceProgram.visitRankStrategies` 按列表顺序逐个尝试：",
                        "UpdateFastStrategy 要求子节点能提供 ONLY_UPDATE_AFTER，RetractStrategy 要求 BEFORE_AND_AFTER，",
                        "返回第一个能满足 `UpdateKindTrait` 要求的方案。"], size=11.5, width=860)
    return f.render(left=20, right=20)


@figure("function-selection")
def fig_function_selection():
    f = Flow("svg-function-selection", "StreamExecRank.translateToPlanInternal：策略到运行时 Function 的选择")
    root = f.node("root", ["`rankStrategy`"], 95, 400, shape="term", fill="#eef2ff")
    f.node("append", ["`AppendFastStrategy`"], 330, 120, fill="#dcfce7", w=200)
    f.node("update", ["`UpdateFastStrategy`"], 330, 420, fill="#fef9c3", w=200)
    f.node("retract", ["`RetractStrategy`"], 330, 600, fill="#fee2e2", w=200)
    f.node("other", ["Undefined 等其它取值"], 330, 700, fill="#f1f5f9", w=200)
    f.node("d1", ["排序字段是单个", "proctime 且 ASC？"], 680, 120, shape="decision", w=250)
    f.node("d2", ["rankRange 为", "[1, 1]（Top-1）？"], 680, 250, shape="decision", w=250)
    f.node("d3", ["rankRange 为", "[1, 1]（Top-1）？"], 680, 420, shape="decision", w=250)
    f.node("f1", ["`AppendOnlyFirstNFunction`", "ValueState<Integer> 计数器"], 1100, 120, fill="#ffedd5", w=340)
    f.node("f2", ["`FastTop1Function`", "ValueState<RowData> + LRU 缓存"], 1100, 250, fill="#ffedd5", w=340)
    f.node("f3", ["`AppendOnlyTopNFunction`", "MapState + LRU 缓存 TopNBuffer"], 1100, 350, fill="#ffedd5", w=340)
    f.node("f4", ["`UpdatableTopNFunction`", "MapState<rowKey, (row, innerRank)>"], 1100, 510, fill="#ffedd5", w=340)
    f.node("f5", ["`RetractableTopNFunction`", "MapState + ValueState<SortedMap>"], 1100, 600, fill="#ffedd5", w=340)
    f.node("f6", ["抛出 `TableException`", "rank strategy is not supported"], 1100, 700, fill="#f1f5f9", w=340)
    for key in ("append", "update", "retract", "other"):
        f.edge("root", key, a_side="right", b_side="left")
    f.edge("append", "d1", a_side="right", b_side="left")
    f.edge("d1", "f1", "是", a_side="right", b_side="left", dy=-5, tlabel=0.3)
    f.edge("d1", "d2", "否", dx=12, dy=5)
    f.edge("d2", "f2", "是", a_side="right", b_side="left", dy=-5, tlabel=0.3)
    f.edge("d2", "f3", "否", a_side="bottom", b_side="left", dx=0, dy=-5, tlabel=0.72)
    f.edge("update", "d3", a_side="right", b_side="left")
    f.edge("d3", "f2", "是", a_side="right", b_side="left", dy=-5, tlabel=0.72, tb=0.78)
    f.edge("d3", "f4", "否", a_side="bottom", b_side="left", dx=0, dy=-5, tlabel=0.72)
    f.edge("retract", "f5", a_side="right", b_side="left")
    f.edge("other", "f6", a_side="right", b_side="left")
    f.c.note(330, 630, ["AppendFast 与 UpdateFast 在 Top-1 时都复用 `FastTop1Function`：此时分区键就是唯一键，",
                        "每个分区只需保存一行。"], size=11.5, width=580)
    f.c.note(40, 745, ["选定 Function 之后再按 `outputRankNumber || hasOffset()`",
                       "选择带序号算法或不带序号算法。"], size=11.5, width=440)
    return f.render(left=20, right=20)


@figure("state-model")
def fig_state_model():
    f = Flow("svg-state-model", "五个 Function 的状态模型：堆内结构（transient）与 Flink State（可恢复）")
    rows = [
        ("`AppendOnlyTopNFunction`", "AppendFast，Top-N", "进入 Top-N 的记录写回",
         ["LRU `Cache<partitionKey, TopNBuffer>`", "`kvSortedMap`，容量 `cacheSize / N` 个 key",
          "`TopNBuffer` = `TreeMap<sortKey, List<RowData>>`"],
         ["`MapState<RowData, List<RowData>>`", "名称 `data-state-with-append`",
          "key 为 sortKey，value 为该键下的记录"]),
        ("`UpdatableTopNFunction`", "UpdateFast，Top-N", "仅在 checkpoint 或缓存淘汰时写回",
         ["LRU `Cache<partitionKey, Tuple2<TopNBuffer, Map>>`",
          "`TopNBuffer` = `TreeMap<sortKey, LinkedHashSet<rowKey>>`",
          "`Map<rowKey, RankRow>`，RankRow 带 `dirty` 标记"],
         ["`MapState<RowData, Tuple2<RowData, Integer>>`", "名称 `data-state-with-update`",
          "key 为 rowKey（upsert key），value 为记录与组内序号"]),
        ("`RetractableTopNFunction`", "Retract，Top-N", "每条记录都写回",
         ["没有堆内缓存", "每次处理都先读状态、处理完再写回"],
         ["`MapState<sortKey, List<RowData>>` 名称 `data-state`",
          "`ValueState<SortedMap<sortKey, Long>>` 名称 `sorted-map`"]),
        ("`FastTop1Function`", "AppendFast / UpdateFast，Top-1", "仅在 checkpoint 或缓存淘汰时写回",
         ["LRU `Cache<partitionKey, RowData>`", "每个分区只有一行"],
         ["`ValueState<RowData>`", "名称 `Top1-Rank-State`"]),
        ("`AppendOnlyFirstNFunction`", "AppendFast，按 proctime 取前 N", "进入前 N 行的记录写回",
         ["没有堆内缓存", "排序键（proctime）单调递增，只需计数"],
         ["`ValueState<Integer>`", "名称 `counterState`，记录已输出的行数"]),
    ]
    y = 70
    for func, sub, when, heap, state in rows:
        n1 = f.node(func + "-f", [sub], 190, y, title=func, w=330)
        cy = y + n1["h"] / 2
        n1["y"] = cy
        f.node(func + "-h", heap, 650, cy, w=440, title="堆内结构（transient）")
        f.node(func + "-s", state, 1235, cy, w=450, fill="#fff7ed", title="Flink State：" + when)
        f.edge(func + "-f", func + "-h", "读写", a_side="right", b_side="left", dy=-5)
        f.edge(func + "-h", func + "-s", "写入", a_side="right", b_side="left", dy=-5)
        y = cy + max(n1["h"], 84) / 2 + 50
    f.width = 1470
    f.height = y + 6
    return f.render(left=20, right=20, bottom=6)


# ----------------------------------------------------------------------------------------
# generic helpers for class diagrams
# ----------------------------------------------------------------------------------------

def seg_hits_rect(p, q, rect):
    (x1, y1), (x2, y2) = p, q
    rx, ry, rw, rh = rect

    def inside(x, y):
        return rx < x < rx + rw and ry < y < ry + rh

    if inside(x1, y1) or inside(x2, y2):
        return True
    dx, dy = x2 - x1, y2 - y1
    # Liang-Barsky
    t0, t1 = 0.0, 1.0
    for pp, qq in ((-dx, x1 - rx), (dx, rx + rw - x1), (-dy, y1 - ry), (dy, ry + rh - y1)):
        if pp == 0:
            if qq < 0:
                return False
            continue
        t = qq / pp
        if pp < 0:
            t0 = max(t0, t)
        else:
            t1 = min(t1, t)
        if t0 > t1:
            return False
    return True


class ClassDiagram:
    """Draws edges first and the class boxes on top of them, then checks the geometry."""

    def __init__(self, uid, title=None):
        self.c = Canvas(uid, title)
        self.classes = []
        self.polylines = []

    def add(self, cls, x, y):
        cls.place(x, y)
        self.classes.append(cls)
        return cls

    def edge(self, src, dst, **kw):
        pts = uml_edge(self.c, src, dst, **kw)
        self.polylines.append((pts, src, dst))

    def render(self, width, height):
        for a, b in overlap(self.classes, [k.name for k in self.classes]):
            self.c.warnings.append("classes overlap: %s / %s" % (a, b))
        for pts, src, dst in self.polylines:
            for k in self.classes:
                if k is src or k is dst:
                    continue
                rect = (k.x, k.y, k.w, k.h)
                if any(seg_hits_rect(p, q, rect) for p, q in zip(pts, pts[1:])):
                    self.c.warnings.append("edge %s -> %s crosses %s" % (src.name, dst.name, k.name))
            for p in pts:
                if p[0] < 0 or p[1] < 0 or p[0] > width or p[1] > height:
                    self.c.warnings.append("edge %s -> %s leaves the canvas" % (src.name, dst.name))
        for k in self.classes:
            if k.x < 0 or k.y < 0 or k.right > width or k.bottom > height:
                self.c.warnings.append("class leaves the canvas: %s" % k.name)
        for cls in self.classes:
            cls.draw(self.c)
        return self.c.render(width, height)


def tree(d, parent, children, bus_y, ta=0.5, tc=None):
    """Generalization bus: every child's top meets one horizontal line, a single hollow
    triangle points from that line to the parent."""
    c = d.c
    px, py = parent.anchor("bottom", ta)
    xs = []
    for i, ch in enumerate(children):
        x, y = ch.anchor("top", (tc[i] if tc else 0.5))
        xs.append(x)
        c.line(x, bus_y, x, y, stroke=LINE, sw=1.3)
    c.line(min(xs + [px]), bus_y, max(xs + [px]), bus_y, stroke=LINE, sw=1.3)
    c.polyline([(px, bus_y), (px, py)], marker_end="tri")
    d.polylines.append(([(px, bus_y), (px, py)], parent, children[0]))


def row(d, specs, x0, y, gap):
    out = []
    x = x0
    for cls in specs:
        out.append(d.add(cls, x, y))
        x = cls.right + gap
    return out


def frame(d, boxes, title, pad=14, extra_bottom=0):
    x0 = min(b.x for b in boxes) - pad
    y0 = min(b.y for b in boxes) - pad - 16
    x1 = max(b.right for b in boxes) + pad
    y1 = max(b.bottom for b in boxes) + pad + extra_bottom
    package(d.c, x0, y0, x1 - x0, y1 - y0, title)
    return (x0, y0, x1, y1)


@figure("class-plan-nodes")
def fig_class_plan_nodes():
    d = ClassDiagram("svg-class-plan-nodes", "计划节点类图：Rank 节点、RankRange 模型与 ExecNode")
    logical = UmlClass("LogicalRank", [], ["copy(traitSet, inputs)"])
    flink_logical = UmlClass("FlinkLogicalRank", ["with FlinkLogicalRel"],
                             ["explainTerms(pw: RelWriter)", "copy(traitSet, inputs)"])
    stream_rank = UmlClass("StreamPhysicalRank", ["rankStrategy: RankProcessStrategy"],
                           ["copy(newStrategy)", "translateToExecNode()"])
    batch_rank = UmlClass("BatchPhysicalRank", ["isGlobal: boolean", "outputRankNumber: boolean"],
                          ["translateToExecNode()"])
    r2 = row(d, [logical, flink_logical, stream_rank, batch_rank], 380, 290, 36)
    rank = UmlClass("Rank", ["partitionKey: ImmutableBitSet", "orderKey: RelCollation", "rankType: RankType",
                             "rankRange: RankRange", "outputRankNumber: boolean"],
                    ["deriveRowType(): RelDataType", "explainTerms(pw: RelWriter)", "estimateRowCount(mq)"],
                    kind="abstract")
    d.add(rank, (r2[0].x + r2[-1].right) / 2 - rank.w / 2, 50)
    tree(d, rank, r2, 262)

    rank_type = d.add(UmlClass("RankType", ["ROW_NUMBER", "RANK", "DENSE_RANK"], kind="enum"), 20, 380)
    rank_range = d.add(UmlClass("RankRange", [], ["toString(inputFieldNames)"], kind="interface"), 200, 470)
    ranges = row(d, [UmlClass("ConstantRankRange", ["rankStart: long", "rankEnd: long"],
                              ["getRankStart()", "getRankEnd()"]),
                     UmlClass("ConstantRankRangeWithoutEnd", ["rankStart: long"]),
                     UmlClass("VariableRankRange", ["rankEndIndex: int"], ["getRankEndIndex()"])],
                 20, 590, 16)
    tree(d, rank_range, ranges, 558, ta=0.2)

    stream_exec = d.add(UmlClass("StreamExecRank", [
        "rankType: RankType", "partitionSpec: PartitionSpec", "sortSpec: SortSpec",
        "rankRange: RankRange", "rankStrategy: RankProcessStrategy", "outputRowNumber: boolean",
        "generateUpdateBefore: boolean"], ["translateToPlanInternal()"]), stream_rank.x, 470)
    batch_exec = d.add(UmlClass("BatchExecRank", ["partitionFields: int[]", "sortFields: int[]",
                                                  "rankStart: long", "rankEnd: long",
                                                  "outputRankNumber: boolean"],
                               ["translateToPlanInternal()"]), batch_rank.x, 470)
    exec_base = d.add(UmlClass("ExecNodeBase<RowData>", ["ExecNode：可序列化的执行计划节点"],
                              kind="external"), 960, 700)

    d.edge(rank, rank_type, kind="assoc", a="left", b="top", ta=0.9, label="rankType", tlabel=0.5, dy=-5)
    d.edge(rank, rank_range, kind="assoc", a="left", b="top", ta=0.76, label="rankRange", tlabel=0.5, dy=-5)
    d.edge(stream_rank, stream_exec, kind="create", label="translateToExecNode()", tlabel=0.55, dy=-5)
    d.edge(batch_rank, batch_exec, kind="create", label="translateToExecNode()", tlabel=0.55, dy=-5)
    d.edge(stream_exec, exec_base, a="bottom", b="top", ta=0.7, tb=0.15)
    d.edge(batch_exec, exec_base, a="bottom", b="top", ta=0.15, tb=0.8)
    d.c.note(20, 735, ["`StreamExecRank` 翻译时创建 `KeyedProcessOperator`（持有 TopNFunction），",
                       "`BatchExecRank` 创建 `RankOperator`，见运行时类图。"], width=690)
    d.c.note(20, 60, ["`Rank` 是 Calcite `SingleRel` 的子类：",
                      "输出行类型 = 输入行类型",
                      "（+ 末尾的序号列）。"], width=280)
    return d.render(1430, 790)


@figure("class-rules-strategy")
def fig_class_rules_strategy():
    d = ClassDiagram("svg-class-rules-strategy", "规则与策略类图：Rank 相关的优化规则、RankProcessStrategy 与 RankUtil")
    strategy = d.add(UmlClass("RankProcessStrategy", [], [
        "analyzeRankProcessStrategies(", "    rank, partitionKey, orderKey)"], kind="interface"), 30, 100)
    impls = d.add(UmlClass("嵌套实现类", [
        "UndefinedStrategy: 转换前的占位符", "AppendFastStrategy: 输入只含 INSERT",
        "RetractStrategy: 输入含更新或删除", "UpdateFastStrategy: 含 primaryKeys"], []), 380, 100)
    util = d.add(UmlClass("RankUtil", [
        "extractRankRange(pred, rankIdx, ...)", "identifyLimitPredicate(pred, rankIdx)",
        "computeWindowBound(limitPred, ...)", "isTop1(rankRange)",
        "getRankNumberColumnIndex(rank)", "canConvertToDeduplicate(rank)"], kind="object"), 730, 100)
    program = d.add(UmlClass("FlinkChangelogModeInferenceProgram", [
        "case rank: StreamPhysicalRank =>", "visitRankStrategies(strategies, ...)"], []), 1080, 100)
    frame(d, [strategy, impls, util, program], "org.apache.flink.table.planner.plan.utils / plan.optimize.program",
          extra_bottom=44)

    base = d.add(UmlClass("FlinkLogicalRankRuleBase", ["operand: Calc over OverAggregate",
                                                       "onMatch(call): 生成 FlinkLogicalRank"],
                          kind="abstract"), 380, 390)
    range_end = d.add(UmlClass("FlinkLogicalRankRuleForRangeEnd", ["matches: 任何 SqlRankFunction",
                                                                   "范围必须指定 rank end"], []), 30, 510)
    const_range = d.add(UmlClass("FlinkLogicalRankRuleForConstantRange", ["matches: 仅 RANK",
                                                                          "仅 ConstantRankRange"], []), 380, 510)
    correlate = d.add(UmlClass("CorrelateSortToRankRule", ["CROSS APPLY (... LIMIT n)", "改写为 ROW_NUMBER 类型的 Rank"],
                               []), 730, 510)
    transpose = d.add(UmlClass("CalcRankTransposeRule", ["Calc 下推到 Rank 下方", "只保留 key 与用到的列"], []), 30, 630)
    const_remove = d.add(UmlClass("ConstantRankNumberColumnRemoveRule", ["ROW_NUMBER 且 rankStart == rankEnd",
                                                                         "序号列改为常量投影"], []), 380, 630)
    redundant_remove = d.add(UmlClass("RedundantRankNumberColumnRemoveRule", ["上层 Calc 未使用序号列",
                                                                             "Rank 不再输出序号列"], []), 730, 630)
    frame(d, [base, range_end, const_range, correlate, transpose, const_remove, redundant_remove],
          "LOGICAL_REWRITE（FlinkStreamRuleSets / FlinkBatchRuleSets）")
    tree(d, base, [range_end, const_range], 492)
    d.edge(base, util, kind="dep", a="top", b="bottom", ta=0.5, tb=0.5, label="extractRankRange", dy=-5)
    d.edge(program, strategy, kind="dep", a="bottom", b="bottom", ta=0.5, tb=0.5,
           label="analyzeRankProcessStrategies", dy=-5, r=80)

    s_rule = d.add(UmlClass("StreamPhysicalRankRule", ["extends ConverterRule", "LOGICAL → STREAM_PHYSICAL",
                                                        "要求按 partitionKey HASH 分布", "strategy 先置为 UNDEFINED"], []), 30, 790)
    dedup = d.add(UmlClass("StreamPhysicalDeduplicateRule", ["extends ConverterRule", "时间属性排序 + Top-1 时优先匹配"],
                           []), 380, 790)
    b_rule = d.add(UmlClass("BatchPhysicalRankRule", ["extends ConverterRule", "LOGICAL → BATCH_PHYSICAL",
                                                      "生成 local + global 两个 Rank"], []), 730, 790)
    remove_local = d.add(UmlClass("RemoveRedundantLocalRankRule", ["extends RelOptRule", "合并相邻的 local / global Rank"],
                                  []), 1080, 790)
    frame(d, [s_rule, dedup, b_rule, remove_local], "PHYSICAL_OPT_RULES")
    return d.render(1420, 930)


@figure("class-runtime")
def fig_class_runtime():
    d = ClassDiagram("svg-class-runtime", "运行时类图：Rank 算子的 Function 继承体系与状态结构")
    ckpt = d.add(UmlClass("CheckpointedFunction", ["initializeState(ctx)", "snapshotState(ctx)"],
                          kind="interface"), 50, 50)
    kpf = d.add(UmlClass("KeyedProcessFunction<K, IN, OUT>", ["processElement(value, ctx, out)"],
                         kind="external"), 380, 50)
    oper = d.add(UmlClass("KeyedProcessOperator", ["userFunction: KeyedProcessFunction",
                                                   "implements OneInputStreamOperator"],
                          ["processElement(StreamRecord)"], kind="external"), 1030, 50)
    ctx = d.add(UmlClass("KeyContext", ["getCurrentKey(): Object", "setCurrentKey(Object)"],
                         kind="interface"), 1030, 190)
    base = d.add(UmlClass("AbstractTopNFunction", [
        "ttlConfig: StateTtlConfig", "sortKeyComparator: Comparator<RowData>",
        "inputRowType: InternalTypeInfo<RowData>", "sortKeySelector: RowDataKeySelector",
        "keyContext: KeyContext", "rankStart / rankEnd: long", "rankEndState: ValueState<Long>",
        "outputRankNumber: boolean"], [
        "open(OpenContext)", "initRankEnd(row: RowData): long", "checkSortKeyInBufferRange(sortKey, buffer)",
        "collectInsert / Delete (out, row, rank)", "collectUpdateBefore / UpdateAfter (out, row, rank)",
        "isInRankRange(rank: long): boolean", "hasOffset(): boolean", "setKeyContext(ctx: KeyContext)",
        "registerMetric(heapSize: long)"], kind="abstract"), 350, 150)
    d.edge(base, kpf, a="top", b="bottom")
    d.edge(oper, kpf, kind="assoc", a="left", b="right", label="userFunction", dy=-5)
    d.edge(oper, ctx, a="bottom", b="top")
    d.edge(base, ctx, kind="assoc", a="right", b="left", ta=0.2, tb=0.5, label="keyContext", dy=-5)

    firstn = d.add(UmlClass("AppendOnlyFirstNFunction", ["state: ValueState<Integer>"],
                            ["processElement(...)"], ), 50, 500)
    top1 = d.add(UmlClass("FastTop1Function", ["dataState: ValueState<RowData>", "kvCache: Cache<RowData, RowData>"],
                          ["processElement(...)", "snapshotState(ctx)"]), 350, 500)
    append = d.add(UmlClass("AppendOnlyTopNFunction", ["dataState: MapState<RowData, List<RowData>>",
                                                       "buffer: TopNBuffer", "kvSortedMap: Cache<RowData, TopNBuffer>"],
                            ["processElement(...)", "initHeapStates()", "processElementWithRowNumber(sortKey, input, out)",
                             "processElementWithoutRowNumber(input, out)"]), 650, 500)
    buf = d.add(UmlClass("TopNBuffer", ["treeMap: TreeMap<RowData, Collection<RowData>>",
                                        "currentTopNum: int", "sortKeyComparator: Comparator<RowData>"],
                         ["put(sortKey, value): int", "remove(sortKey, value)", "removeLast(): RowData",
                          "lastEntry()", "checkSortKeyInBufferRange(sortKey, topNum)"]), 1075, 500)
    updatable = d.add(UmlClass("UpdatableTopNFunction", [
        "dataState: MapState<RowData, Tuple2<RowData, Integer>>", "buffer: TopNBuffer",
        "rowKeyMap: Map<RowData, RankRow>", "kvRowKeyMap: Cache<...>"], [
        "processElement(...)", "snapshotState(ctx)", "processElementWithRowNumber(input, out)",
        "emitRecordsWithRowNumber(...)", "flushBufferToState(rowKeyMap)", "updateInnerRank(oldSortKey)"]), 50, 710)
    rank_row = d.add(UmlClass("RankRow", ["row: RowData", "innerRank: int", "dirty: boolean"], []), 520, 740)
    retract = d.add(UmlClass("RetractableTopNFunction", [
        "dataState: MapState<RowData, List<RowData>>", "treeMap: ValueState<SortedMap<RowData, Long>>",
        "equaliser: RecordEqualiser", "serializableComparator: ComparableRecordComparator"], [
        "processElement(...)", "emitRecordsWithRowNumber(...)", "retractRecordWithRowNumber(...): boolean",
        "retractRecordWithoutRowNumber(...): boolean", "stateStaledErrorHandle()"]), 760, 710)
    cmp_cls = d.add(UmlClass("ComparableRecordComparator", ["compareKeyPositions: int[]", "compareKeyTypes: LogicalType[]",
                                                             "compareOrders: boolean[]", "nullsIsLast: boolean[]"],
                             ["compare(o1, o2): int", "equals(o) / hashCode()"]), 1180, 710)

    tree(d, base, [firstn, top1, append], 470, ta=0.5, tc=[0.5, 0.5, 0.5])
    # the two updating functions join the same bus through the gaps between the row above
    c = d.c
    px, py = base.anchor("bottom", 0.5)
    for cls, gap_x in ((updatable, 320), (retract, 1052)):
        x, y = cls.anchor("top", (gap_x - cls.x) / cls.w)
        c.line(x, y, x, 470, stroke=LINE, sw=1.3)
        c.line(min(x, 155), 470, max(x, 155), 470, stroke=LINE, sw=1.3)
    d.edge(top1, ckpt, a="left", b="right", ta=0.2, tb=0.6)
    d.edge(updatable, ckpt, a="left", b="left", ta=0.15, tb=0.6)
    d.edge(append, buf, kind="assoc", a="right", b="left", ta=0.3, tb=0.3, label="buffer", dy=-5)
    d.edge(updatable, rank_row, kind="assoc", a="right", b="left", ta=0.25, tb=0.5)
    d.edge(retract, cmp_cls, kind="assoc", a="right", b="left", ta=0.2, tb=0.2, label="serializableComparator", dy=-5)
    return d.render(1460, 930)


@figure("class-batch-window")
def fig_class_batch_window():
    d = ClassDiagram("svg-class-batch-window", "批模式 RankOperator 与窗口 Top-N 的类图")
    tso = d.add(UmlClass("TableStreamOperator<OUT>", [], [], kind="external"), 60, 70)
    b_exec = d.add(UmlClass("BatchExecRank", ["partitionFields / sortFields: int[]", "rankStart / rankEnd: long"],
                            ["translateToPlanInternal()"]), 400, 70)
    rank_op = d.add(UmlClass("RankOperator", ["partitionByComp / orderByComp", "rankStart / rankEnd: long",
                                              "rowNum / rank: long", "lastInput: RowData"],
                             ["processElement(StreamRecord)", "emitInternal(element)"]), 60, 180)
    factory = d.add(UmlClass("SimpleOperatorFactory", ["operator: StreamOperator"],
                             ["of(operator)"], kind="external"), 400, 210)
    frame(d, [b_exec, tso, rank_op, factory], "批模式：flink-table-runtime operators.sort")
    d.edge(rank_op, tso, a="top", b="bottom")
    d.edge(b_exec, rank_op, kind="create", a="bottom", b="top", ta=0.2, tb=0.85)
    d.edge(b_exec, factory, kind="create", a="bottom", b="top", ta=0.8, tb=0.5)
    d.edge(factory, rank_op, kind="assoc", a="left", b="right", ta=0.4, tb=0.7, label="of(operator)", dy=-5)

    builder = d.add(UmlClass("WindowRankOperatorBuilder", ["inputSerializer / keySerializer", "sortKeySelector",
                                                           "rankStart / rankEnd: long", "windowEndIndex: int"],
                             ["build(): WindowAggOperator"], kind="object"), 760, 70)
    agg_op = d.add(UmlClass("WindowAggOperator<RowData, ?>", ["slicingWindowProcessor"], [], kind="external"), 1120, 70)
    proc = d.add(UmlClass("WindowRankProcessor", ["windowState: WindowMapState<Long, ...>",
                                                  "rankStart / rankEnd: long"],
                          ["processElement(key, element)", "fireWindow(timerTimestamp, windowEnd)",
                           "prepareCheckpoint()"]), 760, 230)
    comb = d.add(UmlClass("TopNRecordsCombiner", ["dataState: WindowMapState<...>", "topN: long"],
                          ["combine(windowKey, records)"]), 1130, 230)
    buf = d.add(UmlClass("TopNBuffer", [], ["put(sortKey, value)", "checkSortKeyInBufferRange(sortKey, topNum)"]), 950, 400)
    frame(d, [builder, agg_op, proc, comb, buf], "窗口 Top-N：operators.rank.window（ExecNode 为 StreamExecWindowRank）")
    d.edge(builder, agg_op, kind="create", a="right", b="left", label="build()", dy=-5)
    d.edge(builder, proc, kind="create", a="bottom", b="top", ta=0.2, label="new", tlabel=0.3, dy=-5)
    d.edge(builder, comb, kind="create", a="bottom", b="top", ta=0.85, tb=0.5, label="new", tlabel=0.5, dy=-5)
    d.edge(proc, buf, kind="dep", a="bottom", b="top", ta=0.2, tb=0.2, label="fireWindow 时构建", tlabel=0.35, dy=-5)
    d.edge(comb, buf, kind="dep", a="bottom", b="top", ta=0.5, tb=0.8, label="combine 时构建", tlabel=0.65, dy=-5)
    return d.render(1420, 500)


# ----------------------------------------------------------------------------------------
# sequence diagrams
# ----------------------------------------------------------------------------------------

@figure("seq-planning")
def fig_seq_planning():
    s = Sequence("svg-seq-planning", "规划期时序：从 SQL 到 Rank 算子的 Transformation")
    s.p("client", "Client", "TableEnvironment")
    s.p("planner", "Planner", "FlinkPlanner / StreamPlanner")
    s.p("rule", "RankRule", "FlinkLogicalRankRule")
    s.p("strategy", "Strategy", "RankProcessStrategy")
    s.p("exec", "StreamExecRank")
    s.p("oper", "Operator", "KeyedProcessOperator")
    s.msg("client", "planner", "`explainSql(sql)` / `executeSql(sql)`")
    s.self_("planner", "`parse` → `validate` → 转 RelNode：`LogicalProject` + `LogicalFilter`")
    s.self_("planner", "窗口改写：`FlinkLogicalOverAggregate` + `FlinkLogicalCalc`")
    s.msg("planner", "rule", "`onMatch(call)`（LOGICAL_REWRITE）")
    s.note("rule", ["matches：单个窗口分组、单个排名函数、",
                    "`RANGE ... UNBOUNDED PRECEDING AND CURRENT ROW`、",
                    "过滤条件能提取出 RankRange"])
    s.self_("rule", "`RankUtil.extractRankRange(predicate, rankFieldIndex)`")
    s.ret("rule", "planner", "`transformTo(FlinkLogicalRank)`")
    s.self_("planner", "CalcRankTransposeRule 等规则改写，再做物理转换")
    s.self_("planner", "`StreamPhysicalRankRule.convert` → `StreamPhysicalRank(strategy=Undefined)`")
    s.msg("planner", "strategy", "`analyzeRankProcessStrategies(rank, partitionKey, orderKey)`")
    s.note("strategy", ["依次检查：`inputInsertOnly(rank)`、",
                        "`getUpsertKeysInKeyGroupRange`、",
                        "`getRelModifiedMonotonicity`"])
    s.ret("strategy", "planner", "`[AppendFast]` / `[UpdateFast, Retract]` / `[Retract]`")
    s.self_("planner", "`visitRankStrategies`：按序尝试，取第一个满足 UpdateKindTrait 的")
    s.msg("planner", "exec", "`translateToExecNode()`")
    s.ret("exec", "planner", "`StreamExecRank`（JSON 节点 stream-exec-rank）")
    s.msg("client", "exec", "`translateToPlanInternal(planner, config)`")
    s.self_("exec", "`ComparatorCodeGenerator.gen(...)` 生成 sortKeyComparator")
    s.begin("alt", "按 rankStrategy 选择 Function")
    s.self_("exec", "AppendFast → AppendOnlyFirstN / FastTop1 / AppendOnlyTopN")
    s.branch("[else] UpdateFast")
    s.self_("exec", "UpdateFast → FastTop1 / UpdatableTopN")
    s.branch("[else] Retract")
    s.self_("exec", "Retract → RetractableTopN（需要 equaliser）")
    s.end()
    s.msg("exec", "oper", "`new KeyedProcessOperator(function)`")
    s.note("oper", ["随后调用 `function.setKeyContext(operator)`，",
                    "Function 用它取得当前分区 key。"])
    s.ret("exec", "client", "`OneInputTransformation`（算子名 Rank，key 为 partition key）")
    return s.render()


@figure("seq-append-only")
def fig_seq_append_only():
    s = Sequence("svg-seq-append-only", "运行期时序：AppendOnlyTopNFunction 处理一条输入记录（输出序号）")
    s.p("oper", "Operator", "KeyedProcessOperator")
    s.p("func", "TopNFunction", "AppendOnlyTopNFunction")
    s.p("cache", "kvSortedMap", "LRU Cache")
    s.p("buf", "TopNBuffer", "堆内 TreeMap")
    s.p("state", "dataState", "MapState")
    s.msg("oper", "func", "`processElement(input, ctx, out)`")
    s.self_("func", "`initHeapStates()`：`keyContext.getCurrentKey()`")
    s.msg("func", "cache", "`getIfPresent(partitionKey)`")
    s.begin("alt", "缓存未命中（该 key 首次访问或已被淘汰）")
    s.ret("cache", "func", "null")
    s.msg("func", "state", "`iterator()`")
    s.ret("state", "func", "已有的 sortKey → 记录列表")
    s.self_("func", "`new TopNBuffer(comparator, ArrayList::new)` 后 `putAll` 恢复顺序")
    s.msg("func", "cache", "`put(partitionKey, buffer)`")
    s.branch("[else] 命中缓存")
    s.ret("cache", "func", "buffer")
    s.self_("func", "`hitCount++`")
    s.end()
    s.self_("func", "`initRankEnd(input)`；`sortKey = sortKeySelector.getKey(input)`")
    s.msg("func", "buf", "`checkSortKeyInBufferRange(sortKey, topNum = N)`")
    s.ret("buf", "func", "true：优于最差键，或缓冲未满")
    s.note("buf", ["返回 false 时直接结束：", "不写状态，也不输出。"])
    s.msg("func", "buf", "`put(sortKey, copy(input))`")
    s.msg("func", "state", "`put(sortKey, new ArrayList(buffer.get(sortKey)))`")
    s.begin("alt", "outputRankNumber || hasOffset()")
    s.self_("func", "`processElementWithRowNumber`：定位新行名次，其后各行 -U / +U 顺延，末尾 +I")
    s.branch("[else] 不输出序号")
    s.self_("func", "`processElementWithoutRowNumber`：超出 N 则移除末尾并 -D，再 +I")
    s.end()
    s.msg("func", "oper", "`out.collect(JoinedRowData(input, rankNumber))`")
    s.note(("state", "oper"), ["checkpoint 时只有 `dataState` 进入快照；堆内的 `kvSortedMap` 与 `TopNBuffer` 是 transient，",
                               "恢复后在该 key 第一次被访问时由 `initHeapStates()` 重建。"])
    return s.render()


@figure("seq-updatable")
def fig_seq_updatable():
    s = Sequence("svg-seq-updatable", "运行期时序：UpdatableTopNFunction 处理一条已在 Top-N 中的记录的更新")
    s.p("oper", "Operator", "KeyedProcessOperator")
    s.p("func", "TopNFunction", "UpdatableTopNFunction")
    s.p("map", "rowKeyMap", "堆内 Map<rowKey, RankRow>")
    s.p("buf", "TopNBuffer", "堆内 TreeMap")
    s.p("state", "dataState", "MapState")
    s.msg("oper", "func", "`processElement(+U[book, b3, 2], ctx, out)`")
    s.self_("func", "`initHeapStates()`：从缓存或 `dataState` 得到 TopNBuffer 与 rowKeyMap")
    s.msg("func", "map", "`containsKey(rowKey)`")
    s.ret("map", "func", "true（该行已在 Top-N 中）")
    s.self_("func", "`compare = sortKeyComparator.compare(newSortKey, oldSortKey)`")
    s.begin("alt", "compare == 0：排序键不变，名次不变")
    s.msg("func", "map", "`put(rowKey, RankRow(copy(input), innerRank, true))`")
    s.self_("func", "`collectUpdateBefore(oldRow, rank)` 与 `collectUpdateAfter(input, rank)`")
    s.branch("[else] compare < 0：排序键变优（策略保证的方向）")
    s.msg("func", "buf", "`rowNumber(oldSortKey, rowKey, buffer)`")
    s.ret("buf", "func", "oldRank")
    s.msg("func", "buf", "`remove(oldSortKey, rowKey)`，再 `put(sortKey, rowKey)`")
    s.msg("func", "map", "`put(rowKey, RankRow(copy(input), size, dirty = true))`")
    s.self_("func", "`updateInnerRank(oldSortKey)`：重排旧键下各行的组内序号")
    s.self_("func", "`emitRecordsWithRowNumber(...)`：受影响名次逐个 -U / +U")
    s.branch("[else] compare > 0：违反单调性")
    s.self_("func", "lenient 模式只打 WARN，调用 `emitRecordsWithRowNumberIgnoreStateError`")
    s.end()
    s.note(("func", "buf"), ["新行（rowKey 不在 rowKeyMap）走另一分支：",
                             "`checkSortKeyInBufferRange` 通过后 `put`，",
                             "被挤出 Top-N 的行从 `rowKeyMap` 与 `dataState` 删除。"])
    s.msg("oper", "func", "`snapshotState(ctx)`（checkpoint 屏障到达）")
    s.begin("loop", "缓存中的每个 partitionKey")
    s.msg("func", "state", "`put(rowKey, (row, innerRank))`：只写 dirty 的 RankRow")
    s.ret("state", "func", "dirty 置回 false")
    s.end()
    s.note(("func", "state"), ["缓存因容量不足被淘汰（`RemovalCause.SIZE`）时，",
                               "`CacheRemovalListener` 同样会先把脏数据写回；",
                               "因 TTL 过期而被淘汰时不写回。"])
    return s.render()


@figure("seq-retract")
def fig_seq_retract():
    s = Sequence("svg-seq-retract", "运行期时序：RetractableTopNFunction 处理累加与回撤消息")
    s.p("oper", "Operator", "KeyedProcessOperator")
    s.p("func", "TopNFunction", "RetractableTopNFunction")
    s.p("tree", "treeMap", "ValueState<SortedMap>")
    s.p("state", "dataState", "MapState")
    s.msg("oper", "func", "`processElement(input, ctx, out)`")
    s.msg("func", "tree", "`value()`")
    s.ret("tree", "func", "`SortedMap<sortKey, count>`（为 null 时新建 TreeMap）")
    s.self_("func", "`sortKey = getKey(input)`；判断 `isAccumulateMsg(input)`；把 RowKind 改成 INSERT")
    s.begin("alt", "accumulate：+I 或 +U")
    s.self_("func", "`sortedMap` 中该 sortKey 的计数加 1")
    s.begin("alt", "outputRankNumber || hasOffset()")
    s.self_("func", "`emitRecordsWithRowNumber`：新行名次之后的所有行 -U / +U 顺延，末尾 +I")
    s.branch("[else]")
    s.self_("func", "`emitRecordsWithoutRowNumber`：新行进入 Top-N 则 +I，被挤出的行 -D")
    s.end()
    s.msg("func", "state", "`put(sortKey, inputs + input)`")
    s.branch("retract：-U 或 -D")
    s.begin("alt", "outputRankNumber || hasOffset()")
    s.self_("func", "`retractRecordWithRowNumber`：删除该行，其后各行 -U / +U 上移，末尾 -D")
    s.branch("[else]")
    s.self_("func", "`retractRecordWithoutRowNumber`：-D 被删行，越界行升级为 +I")
    s.end()
    s.self_("func", "该 sortKey 的计数减 1，减到 0 时移除该键")
    s.begin("opt", "stateRemoved == false（该行不在 Top-N 的状态里）")
    s.msg("func", "state", "用 `equaliser` 从列表中找到并移除 input")
    s.end()
    s.end()
    s.msg("func", "tree", "`update(sortedMap)`")
    s.note(("func", "state"), ["状态因 TTL 过期后再收到回撤消息时，",
                               "`stateStaledErrorHandle` 在 lenient 模式下只打 WARN，",
                               "但结果可能不正确：应保证 state ttl 长于数据间隔。"])
    return s.render()


@figure("seq-top1-firstn")
def fig_seq_top1_firstn():
    s = Sequence("svg-seq-top1-firstn", "运行期时序：FastTop1Function 与 AppendOnlyFirstNFunction")
    s.p("oper", "Operator", "KeyedProcessOperator")
    s.p("top1", "FastTop1Function", "Top-1")
    s.p("firstn", "FirstNFunction", "AppendOnlyFirstNFunction")
    s.p("state", "state", "ValueState")
    s.begin("alt", "FastTop1Function：rankRange 为 [1, 1]")
    s.msg("oper", "top1", "`processElement(input, ctx, out)`")
    s.self_("top1", "`prevRow = kvCache.getIfPresent(key)`，未命中则读 `dataState.value()`")
    s.begin("alt", "prevRow == null：该分区的第一行")
    s.msg("top1", "state", "`kvCache.put(key, copy(input))`")
    s.self_("top1", "`collectInsert(input, 1)`")
    s.branch("[else] 已有 Top-1")
    s.self_("top1", "`compare(curSortKey, oldSortKey)`")
    s.begin("opt", "compare < 0：新行更优")
    s.msg("top1", "state", "`kvCache.put(key, copy(input))`")
    s.self_("top1", "`collectUpdateBefore(prevRow, 1)`，`collectUpdateAfter(input, 1)`")
    s.end()
    s.end()
    s.msg("oper", "top1", "`snapshotState(ctx)`：把缓存中的每个 key 写回 `dataState`")
    s.branch("[else] AppendOnlyFirstNFunction：按 proctime 升序取前 N 行")
    s.msg("oper", "firstn", "`processElement(input, ctx, out)`")
    s.msg("firstn", "state", "`value()`：已输出的行数 currentRank")
    s.begin("alt", "currentRank >= rankEnd")
    s.ret("state", "firstn", "已满")
    s.self_("firstn", "直接 return：不输出，也不写状态")
    s.branch("[else] 未满")
    s.msg("firstn", "state", "`update(currentRank + 1)`")
    s.self_("firstn", "`collectInsert(input, currentRank)`")
    s.end()
    s.end()
    return s.render()


# ----------------------------------------------------------------------------------------
# injection
# ----------------------------------------------------------------------------------------

MARK = re.compile(r"<!--(DIAGRAM|DATA|SNIPPET):([\w:.\-/]+)-->(.*?)<!--/\1:\2-->", re.S)
FLINK_REPO = os.path.join(ROOT, "..", "..", "repos", "flink")


def esc(text):
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def load_demo():
    """demo-out/demo-output.txt -> {case: {section: text}}."""
    text = open(os.path.join(ROOT, "demo-out", "demo-output.txt"), encoding="utf-8").read()
    cases = {}
    order = []
    for block in text.split("#### BEGIN ")[1:]:
        name, rest = block.split("\n", 1)
        name = name.strip()
        rest = rest.split("#### END", 1)[0]
        sections = {}
        cur = None
        for line in rest.splitlines():
            m = re.match(r"^---- (.+)$", line)
            if m:
                cur = m.group(1)
                sections[cur] = []
            elif cur is not None:
                sections[cur].append(line)
        cases[name] = {k: "\n".join(v).strip("\n") for k, v in sections.items()}
        order.append(name)
    cases["__order__"] = order
    return cases


def section_of(plan_text, title):
    """One '== title ==' section of an EXPLAIN output."""
    m = re.search(r"^== %s ==\n(.*?)(?=^== |\Z)" % re.escape(title), plan_text, re.S | re.M)
    return m.group(1).strip("\n") if m else ""


def changelog_table(lines):
    rows = []
    for line in lines:
        m = re.match(r"^([+-][IUD])\[(.*)\]$", line)
        if not m:
            continue
        flag, payload = m.group(1), m.group(2)
        rows.append('<tr><td><span class="flag %s">%s</span></td><td>%s</td></tr>'
                    % ({"+I": "k-i", "-U": "k-ub", "+U": "k-ua", "-D": "k-d"}[flag], flag, esc(payload)))
    if not rows:
        return "<p>（无输出）</p>"
    return "<table class=\"changelog\"><thead><tr><th>标志</th><th>行</th></tr></thead><tbody>%s</tbody></table>" % "".join(rows)


CASE_TITLES = {
    "caseA_top2_rownum": "Case A：Top-2，输出 row_num",
    "caseB_top2_no_rownum": "Case B：Top-2，不输出 row_num",
    "caseA2_top2_rownum_evict": "Case A2：更优记录后到，原记录被挤出（输出 row_num）",
    "caseB2_top2_no_rownum_evict": "Case B2：更优记录后到，原记录被挤出（不输出 row_num）",
    "caseC_updatefast": "Case C：按 COUNT(*) 排序（UpdateFast）",
    "caseD_retract": "Case D：按 SUM(amount) 排序（Retract）",
    "caseE_firstn_proctime": "Case E：按 proctime 取前 N 行",
    "caseF_fast_top1": "Case F：Top-1",
    "caseG_variable_rank_range": "Case G：N 来自输入列",
    "caseH_batch_rank": "Case H（批模式）：RANK()",
    "caseI_batch_rownumber": "Case I（批模式）：ROW_NUMBER()",
    "caseJ_stream_rank": "Case J（流模式）：RANK() 被拒绝",
    "caseK_stream_dense_rank": "Case K（流模式）：DENSE_RANK() 被拒绝",
    "caseL_batch_dense_rank": "Case L（批模式）：DENSE_RANK()",
}


def walk_mode(case):
    s = case["steps"][0]["state"][0]
    if "buffer" in s:
        return "updatable" if s["dataState"] and isinstance(s["dataState"][0][1], int) else "append"
    if "sortedMap" in s:
        return "retract"
    return "top1" if "row" in s else "firstn"


def walk_state(mode, st, rank_end=None):
    if "buffer" in st:
        text = "TopNBuffer：" + "，".join(
            "%s→%s%s" % (r[0], r[1][1], "（已撤回，待清理）" if rank_end is not None and i + 1 > rank_end else "")
            for i, r in enumerate(st["buffer"]))
        if mode == "append":
            text += "；data-state：" + "，".join("%s→[%s]" % (e[0], ", ".join(r[1] for r in e[1])) for e in st["dataState"])
        else:
            text += "；data-state：" + "，".join("%s→%s" % (e[0][1], e[1]) for e in st["dataState"])
        return text
    if "sortedMap" in st:
        return "sorted-map：" + "，".join("%s→%s" % (e[0], e[1]) for e in st["sortedMap"]) + \
            "；data-state：" + "，".join("%s→[%s]" % (e[0], ", ".join(r[1] for r in e[1])) for e in st["dataState"])
    if "row" in st:
        return "Top-1 行：" + (", ".join(str(v) for v in st["row"]) if st["row"] else "无")
    return "已输出行数：" + str(st["count"])


FLAG = {"+I": "k-i", "-U": "k-ub", "+U": "k-ua", "-D": "k-d"}


def steps_table(case_name):
    case = json.load(open(os.path.join(ROOT, "demo-out", "walkthrough.json"), encoding="utf-8"))[case_name]
    mode = walk_mode(case)
    rows = []
    for i, st in enumerate(case["steps"]):
        key = st["in"][1][0]
        own = [x for x in st["state"] if x["key"] == key]
        rank_end = case.get("rankEnd")
        state = walk_state(mode, own[0], rank_end) if own else "（无）"
        others = [x for x in st["state"] if x["key"] != key]
        if others:
            state += "<br><span class=\"muted\">其它分区 " + "；".join(
                "%s：%s" % (x["key"], walk_state(mode, x, rank_end)) for x in others) + "</span>"
        src = ""
        if "src" in st:
            src = "<br><span class=\"muted\">由输入行 (%s) 触发</span>" % esc(", ".join(str(v) for v in st["src"]))
        out = "<br>".join('<span class="flag %s">%s</span> %s' % (
            FLAG[m[0]], m[0], esc(", ".join(str(v) for v in m[1]))) for m in st["out"]) or "<span class=\"muted\">（无输出）</span>"
        rows.append("<tr><td>%d</td><td><span class=\"flag %s\">%s</span> %s%s</td><td>%s</td><td>%s</td></tr>" % (
            i + 1, FLAG[st["in"][0]], st["in"][0], esc(", ".join(str(v) for v in st["in"][1])), src, state, out))
    return "<table class=\"grid steps\"><thead><tr><th>步</th><th>输入</th><th>处理后的分区状态</th><th>输出</th></tr></thead><tbody>%s</tbody></table>" % "".join(rows)


def snippet(name, demo):
    kind, _, arg = name.partition(":")
    if kind == "steps":
        return steps_table(arg)
    if kind == "src":
        path, _, lines = arg.partition(":")
        full = os.path.join(FLINK_REPO, path)
        if not os.path.isfile(full):
            print("  ERROR source link target does not exist: %s" % path)
        text = os.path.basename(path) + (":" + lines if lines else "")
        return '<a class="src" href="%s" title="%s">%s</a>' % (
            os.path.relpath(full, ROOT).replace(os.sep, "/"), esc(path), esc(text))
    if kind == "sql":
        sql = open(os.path.join(ROOT, "sql", arg + ".sql"), encoding="utf-8").read()
        body = "\n".join(l for l in sql.splitlines() if not l.startswith("--")).strip("\n")
        return '<pre class="sql"><code>%s</code></pre>' % esc(body)
    if kind == "execjson":
        text = open(os.path.join(ROOT, "demo-out", arg + ".explain.txt"), encoding="utf-8").read()
        body = text.split("== Physical Execution Plan ==", 1)[1]
        nodes = json.loads(body)["nodes"]
        rows = []
        for n in nodes:
            preds = "，".join("%s（%s）" % (p["id"], p["ship_strategy"]) for p in n.get("predecessors", [])) or "无"
            rows.append("<tr><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>" % (
                n["id"], esc(n["type"]), esc(preds), esc(n["pact"])))
        return ("<table class=\"grid\"><thead><tr><th>id</th><th>算子</th><th>上游（数据交换方式）</th><th>类型</th></tr></thead>"
                "<tbody>%s</tbody></table>" % "".join(rows))
    if kind in ("plan", "execplan", "ast", "output", "error", "changelogplan"):
        case = demo[arg]
        titles = {"plan": "Optimized Physical Plan", "execplan": "Optimized Execution Plan",
                  "ast": "Abstract Syntax Tree"}
        if kind == "changelogplan":
            text = section_of(case.get("PLAN WITH CHANGELOG MODE", ""), "Optimized Physical Plan")
            return '<pre class="plan"><code>%s</code></pre>' % esc(text)
        if kind in titles:
            text = section_of(case.get("PLAN", ""), titles[kind])
            return '<pre class="plan"><code>%s</code></pre>' % esc(text)
        if kind == "output":
            return changelog_table(case.get("OUTPUT", "").splitlines())
        if kind == "error":
            return "<pre class=\"plan error\"><code>%s</code></pre>" % esc(case.get("ERROR", ""))
    if kind == "demo-cases":
        out = []
        for name in demo["__order__"]:
            case = demo[name]
            out.append("<details class=\"case\"><summary>%s <code>%s</code></summary>" % (
                esc(CASE_TITLES.get(name, name)), esc(name)))
            out.append("<h4>SQL</h4>")
            out.append(snippet("sql:" + name, demo))
            out.append("<h4>物理计划（含 changelog mode）</h4>")
            if "PLAN WITH CHANGELOG MODE" in case:
                out.append('<pre class="plan"><code>%s</code></pre>' % esc(
                    section_of(case["PLAN WITH CHANGELOG MODE"], "Optimized Physical Plan")))
            elif "PLAN" in case:
                out.append('<pre class="plan"><code>%s</code></pre>' % esc(
                    section_of(case["PLAN"], "Optimized Physical Plan")))
            else:
                out.append('<pre class="plan error"><code>%s</code></pre>' % esc(case.get("ERROR", "")))
            if "OUTPUT" in case:
                out.append("<h4>输出</h4>")
                out.append(changelog_table(case["OUTPUT"].splitlines()))
            out.append("<p>完整 EXPLAIN 输出见 <code>demo-out/%s.explain.txt</code>。</p></details>" % esc(name))
        return "\n".join(out)
    raise SystemExit("unknown snippet %s" % name)


def inject():
    for fn in sorted(os.listdir(ROOT)):
        if not fn.endswith(".html"):
            continue
        path = os.path.join(ROOT, fn)
        html = open(path, encoding="utf-8").read()
        used = set()
        demo = None
        errors = []

        def replace(m):
            kind, name, old = m.group(1), m.group(2), m.group(3)
            used.add(name)
            if kind == "DIAGRAM":
                if name not in FIGURES:
                    errors.append("unknown diagram %s in %s" % (name, fn))
                    return m.group(0)
                svg = FIGURES[name]()
                standalone = os.path.join(ROOT, "diagrams", name + ".svg")
                os.makedirs(os.path.dirname(standalone), exist_ok=True)
                with open(standalone, "w", encoding="utf-8") as f:
                    f.write('<?xml version="1.0" encoding="UTF-8"?>\n' + svg + "\n")
                return ("<!--DIAGRAM:%s-->\n%s\n<a class=\"zoom\" href=\"diagrams/%s.svg\" target=\"_blank\" "
                        "rel=\"noopener\">新窗口打开原尺寸 SVG</a>\n<!--/DIAGRAM:%s-->" % (name, svg, name, name))
            if kind == "DATA":
                data = json.load(open(os.path.join(ROOT, "demo-out", name + ".json"), encoding="utf-8"))
                payload = json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
                return "<!--DATA:%s-->\n<script id=\"data-%s\" type=\"application/json\">%s</script>\n<!--/DATA:%s-->" % (
                    name, name, payload, name)
            nonlocal demo
            if demo is None:
                demo = load_demo()
            return "<!--SNIPPET:%s-->\n%s\n<!--/SNIPPET:%s-->" % (name, snippet(name, demo), name)

        html = MARK.sub(replace, html)
        open(path, "w", encoding="utf-8").write(html)
        for name in set(FIGURES) - used:
            if not any(name in open(os.path.join(ROOT, f), encoding="utf-8").read()
                       for f in os.listdir(ROOT) if f.endswith(".html")):
                errors.append("diagram %s is not embedded in any page" % name)
        for e in errors:
            print("  ERROR", e)
    return not errors


def main():
    only = sys.argv[1:]
    if only:
        for name in only:
            svg = FIGURES[name]()
            open(os.path.join(ROOT, "diagrams", name + ".svg"), "w", encoding="utf-8").write(svg)
            print("wrote diagrams/%s.svg" % name)
        return 0
    ok = inject()
    import svgkit
    for w in svgkit.WARNINGS:
        print("  WARNING", w)
    print("build %s: %d diagrams" % ("finished" if ok and not svgkit.WARNINGS else "FINISHED WITH PROBLEMS", len(FIGURES)))
    return 0 if ok and not svgkit.WARNINGS else 1


if __name__ == "__main__":
    sys.exit(main())
