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

from svgkit import Flow, grid, row  # noqa: E402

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
        ("window", "proc", "② 窗口改写（PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW）", [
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
        f.edge(a, b, "否" if a == "dedup" else None, dy=(-4, 10)[a == "dedup"])
    dedup_yes = f.node("dedup_yes", ["`StreamPhysicalDeduplicateRule` 先匹配：改写成去重算子，", "不再生成 Rank 节点"],
                       1170, nodes["dedup"]["y"], shape="proc", fill="#f1f5f9")
    f.edge("dedup", "dedup_yes", "是", a_side="right", b_side="left", tlabel=0.35, dy=-5)
    c = f.c
    ny = nodes["rank"]["y"]
    c.note(905, ny - 34, ["匹配条件",
                          "单个窗口分组，单个排名函数",
                          "窗口帧下界 `UNBOUNDED PRECEDING`、",
                          "上界 `CURRENT ROW`（不区分 ROWS / RANGE）",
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
    f.width = 1400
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
    f.edge("d3", "r4", "否", a_side="right", b_side="right", dx=12, dy=5)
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
    f.node("other", ["Undefined 等其它取值"], 330, 716, fill="#f1f5f9", w=200)
    f.node("d1", ["排序字段是单个", "proctime 且 ASC？"], 680, 120, shape="decision", w=250)
    f.node("d2", ["rankRange 为", "[1, 1]（Top-1）？"], 680, 250, shape="decision", w=250)
    f.node("d3", ["rankRange 为", "[1, 1]（Top-1）？"], 680, 420, shape="decision", w=250)
    f.node("f1", ["`AppendOnlyFirstNFunction`", "ValueState<Integer> 计数器"], 1100, 120, fill="#ffedd5", w=340)
    f.node("f2", ["`FastTop1Function`", "ValueState<RowData> + LRU 缓存"], 1100, 250, fill="#ffedd5", w=340)
    f.node("f3", ["`AppendOnlyTopNFunction`", "MapState + LRU 缓存 TopNBuffer"], 1100, 350, fill="#ffedd5", w=340)
    f.node("f4", ["`UpdatableTopNFunction`", "MapState<rowKey, (row, innerRank)>"], 1100, 510, fill="#ffedd5", w=340)
    f.node("f5", ["`RetractableTopNFunction`", "MapState + ValueState<SortedMap>"], 1100, 600, fill="#ffedd5", w=340)
    f.node("f6", ["抛出 `TableException`", "rank strategy is not supported"], 1100, 716, fill="#f1f5f9", w=340)
    f.fan("root", ["append", "update", "retract", "other"])
    f.edge("append", "d1", a_side="right", b_side="left")
    f.edge("d1", "f1", "是", a_side="right", b_side="left", dy=-5, tlabel=0.3)
    f.edge("d1", "d2", "否", dx=12, dy=5)
    f.edge("d2", "f2", "是", a_side="right", b_side="left", dy=-5, tlabel=0.3)
    f.edge("d2", "f3", "否", a_side="bottom", b_side="left", dx=0, dy=-5, tlabel=0.72)
    f.edge("update", "d3", a_side="right", b_side="left")
    f.edge("d3", "f2", "是", a_side="right", b_side="left", dy=-5, tlabel=0.5, tb=0.78)
    f.edge("d3", "f4", "否", a_side="bottom", b_side="left", ta=0.25, tb=0.5, dx=0, dy=-5)
    f.edge("retract", "f5", a_side="right", b_side="left")
    f.edge("other", "f6", a_side="right", b_side="left")
    f.c.note(330, 630, ["AppendFast 与 UpdateFast 在 Top-1 时都复用 `FastTop1Function`：名次范围为 [1, 1]，",
                        "每个分区只需保存一行。UpdateFast 的前提是上游的 upsert key 包含分区键，",
                        "且排序字段在该键下单调变化。"], size=11.5, width=580)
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









# ----------------------------------------------------------------------------------------
# sequence diagrams
# ----------------------------------------------------------------------------------------











# ----------------------------------------------------------------------------------------
# injection
# ----------------------------------------------------------------------------------------

MARK = re.compile(r"<!--(DIAGRAM|DATA|SNIPPET):([\w:.\-/]+)-->(.*?)<!--/\1:\2-->", re.S)
FLINK_REPO = os.path.join(ROOT, "..", "..", "repos", "flink")


# ----------------------------------------------------------------------------------------
# UML diagrams: drawn with PlantUML; the sources are diagrams/<name>.puml
# ----------------------------------------------------------------------------------------

sys.path.append(os.environ.get("SKILL_SCRIPTS", "/root/gfv/.opencode/skills/flink-operator-html-analysis/scripts"))
import puml  # noqa: E402

UML = ["class-plan-nodes", "class-rules-strategy", "class-runtime", "class-batch-window",
       "seq-planning", "seq-append-only", "seq-updatable", "seq-retract", "seq-top1-firstn"]


def puml_figure(name):
    def draw():
        source = open(os.path.join(ROOT, "diagrams", name + ".puml"), encoding="utf-8").read()
        return puml.plantuml_svg(source, name=name)
    return draw


for _name in UML:
    figure(_name)(puml_figure(_name))

# a diagram wider than WIDE px uses the whole window width instead of being shrunk to the page
WIDE = 1800
FIGURE = re.compile(r'<figure class="diagram( wide)?" id="(fig-[\w-]+)">\s*<div class="frame">\s*'
                    r'<!--DIAGRAM:[\w-]+-->\s*<svg[^>]*viewBox="[-\d.]+ [-\d.]+ ([\d.]+)')


def tag_wide_figures():
    switched = 0
    for name in sorted(f for f in os.listdir(ROOT) if f.endswith(".html")):
        path = os.path.join(ROOT, name)
        text = open(path, encoding="utf-8").read()

        def mark(m):
            nonlocal switched
            wide = float(m.group(3)) > WIDE
            if wide != bool(m.group(1)):
                switched += 1
            head = '<figure class="diagram%s" id="%s">' % (" wide" if wide else "", m.group(2))
            return head + m.group(0)[m.group(0).index(">") + 1:]

        tagged = FIGURE.sub(mark, text)
        if tagged != text:
            open(path, "w", encoding="utf-8").write(tagged)
    return switched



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
    print("figures using the full window width: switched %d" % tag_wide_figures())
    import svgkit
    for w in svgkit.WARNINGS:
        print("  WARNING", w)
    print("build %s: %d diagrams" % ("finished" if ok and not svgkit.WARNINGS else "FINISHED WITH PROBLEMS", len(FIGURES)))
    return 0 if ok and not svgkit.WARNINGS else 1


if __name__ == "__main__":
    sys.exit(main())
