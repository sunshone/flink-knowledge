#!/usr/bin/env python3
"""Generates the diagrams and fills the generated blocks of the pages.

    python3 tools/build.py            # rewrite every marked block of every page
    python3 tools/build.py NAME ...   # redraw only these diagrams

The UML diagrams are PlantUML sources in diagrams/*.puml, rendered with builder.uml(); the flow
chart is drawn with svgkit. The snippets turn the output of verify/OptimizeProbe.java
(demo-out/demo-output.txt) into HTML:

    p:<case>:<section>      one section of a case, printed verbatim
    bl:<case>:<section>     only the block summary lines of a section (case_blocks)
    steps:<case>            the replay of the program chain, one row per step
    pg:<case>:<step>        the plan printed after one replay step; <step> is the bracketed
                            index plus the sub-program path, e.g. 4.1.2.1 for
                            "[4] predicate_pushdown.1.2@1" and 3 for "[3] default_rewrite"
    rules:<case>:<n>        entry n (counting from 0) of the rule attribution of a case
    rc:<case>               whether the replayed plan equals PlannerBase.optimize(root)
    cases                   the list of cases for the overview page
    a:<alias>               a link into the Flink source; the aliases are in ANCHORS
"""
import os
import re
import sys

sys.dont_write_bytecode = True  # leave no __pycache__ in the skill's scripts directory

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.environ.get("SKILL_SCRIPTS",
                                  "/root/gfv/.opencode/skills/flink-operator-html-analysis/scripts"))

from pagebuild import PageBuilder, esc  # noqa: E402
from svgkit import Flow, rich_width  # noqa: E402

PL = "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/"
PLJ = "flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/"
API = "flink-table/flink-table-api-java/src/main/java/org/apache/flink/table/api/"
PROG = PL + "plan/optimize/program/"
RULES = PL + "plan/rules/"
PHYS = RULES + "physical/stream/"
DELEG = PL + "delegation/"

# alias -> (path relative to the Flink repository, line range): <!--SNIPPET:a:alias-->
ANCHORS = {
    # entry point and optimizer pipeline
    "env-translate": (API + "internal/TableEnvironmentImpl.java", "1295-1297"),
    "planner-translate": (DELEG + "PlannerBase.scala", "170-183"),
    "translate-to-rel": (DELEG + "PlannerBase.scala", "187-316"),
    "planner-optimize": (DELEG + "PlannerBase.scala", "319-330"),
    "stream-get-optimizer": (DELEG + "StreamPlanner.scala", "77"),
    "batch-get-optimizer": (DELEG + "BatchPlanner.scala", "70"),
    "optimizer-trait": (PL + "plan/optimize/Optimizer.scala", "26-37"),
    "optimize-program": (PROG + "FlinkOptimizeProgram.scala", "29-33"),
    "csg-optimize": (PL + "plan/optimize/CommonSubGraphBasedOptimizer.scala", "78-109"),
    "expand-intermediate": (PL + "plan/optimize/CommonSubGraphBasedOptimizer.scala", "135-159"),
    "stream-do-optimize": (PL + "plan/optimize/StreamCommonSubGraphBasedOptimizer.scala", "106-125"),
    "optimize-sink-blocks": (PL + "plan/optimize/StreamCommonSubGraphBasedOptimizer.scala", "50-104"),
    "optimize-block": (PL + "plan/optimize/StreamCommonSubGraphBasedOptimizer.scala", "127-164"),
    "optimize-tree": (PL + "plan/optimize/StreamCommonSubGraphBasedOptimizer.scala", "180-221"),
    "propagate-traits": (PL + "plan/optimize/StreamCommonSubGraphBasedOptimizer.scala", "236-296"),
    "create-intermediate": (PL + "plan/optimize/StreamCommonSubGraphBasedOptimizer.scala", "298-321"),
    "post-optimize": (PL + "plan/optimize/StreamCommonSubGraphBasedOptimizer.scala", "340-342"),
    "should-skip-minibatch": (PL + "plan/utils/FlinkRexUtil.scala", "97-121"),
    "batch-optimizer": (PL + "plan/optimize/BatchCommonSubGraphBasedOptimizer.scala", "37-114"),
    # block plan
    "block-build": (PL + "plan/optimize/RelNodeBlock.scala", "387-404"),
    "block-reuse-nodes": (PL + "plan/optimize/RelNodeBlock.scala", "414-425"),
    "block-builder": (PL + "plan/optimize/RelNodeBlock.scala", "226-279"),
    "block-valid-breakpoint": (PL + "plan/optimize/RelNodeBlock.scala", "281-306"),
    "block-outputs": (PL + "plan/optimize/RelNodeBlock.scala", "308-349"),
    "rel-node-block": (PL + "plan/optimize/RelNodeBlock.scala", "93-176"),
    "rel-node-wrapper": (PL + "plan/optimize/RelNodeBlock.scala", "179-223"),
    "block-scaladoc": (PL + "plan/optimize/RelNodeBlock.scala", "60-87"),
    "block-options": (PL + "plan/optimize/RelNodeBlock.scala", "353-375"),
    "subplan-reuser": (PL + "plan/reuse/SubplanReuser.scala", "55-74"),
    "same-rel-shuttle": (PL + "plan/utils/RelShuttles.scala", "175-193"),
    "reuse-options": (API + "config/OptimizerConfigOptions.java", "88-103"),
    "join-reorder-option": (API + "config/OptimizerConfigOptions.java", "133-139"),
    "bushy-threshold": (API + "config/OptimizerConfigOptions.java", "141-146"),
    # programs
    "stream-program-names": (PROG + "FlinkStreamProgram.scala", "29-45"),
    "stream-program-subquery": (PROG + "FlinkStreamProgram.scala", "47-87"),
    "stream-program-temporal": (PROG + "FlinkStreamProgram.scala", "89-111"),
    "stream-program-decorrelate": (PROG + "FlinkStreamProgram.scala", "113-129"),
    "stream-program-default": (PROG + "FlinkStreamProgram.scala", "131-140"),
    "stream-program-predicate": (PROG + "FlinkStreamProgram.scala", "142-205"),
    "stream-program-join-reorder": (PROG + "FlinkStreamProgram.scala", "207-231"),
    "stream-program-project": (PROG + "FlinkStreamProgram.scala", "233-241"),
    "stream-program-logical": (PROG + "FlinkStreamProgram.scala", "243-250"),
    "stream-program-logical-rewrite": (PROG + "FlinkStreamProgram.scala", "252-270"),
    "stream-program-time-indicator": (PROG + "FlinkStreamProgram.scala", "272-273"),
    "stream-program-physical": (PROG + "FlinkStreamProgram.scala", "275-282"),
    "stream-program-physical-rewrite": (PROG + "FlinkStreamProgram.scala", "284-319"),
    "chained-program": (PROG + "FlinkChainedProgram.scala", "43-70"),
    "chained-edit": (PROG + "FlinkChainedProgram.scala", "72-161"),
    "group-program": (PROG + "FlinkGroupProgram.scala", "38-82"),
    "ruleset-program": (PROG + "FlinkRuleSetProgram.scala", "33-67"),
    "hep-ruleset-program": (PROG + "FlinkHepRuleSetProgram.scala", "42-79"),
    "hep-exec-type": (PROG + "FlinkHepRuleSetProgram.scala", "103-130"),
    "hep-program": (PROG + "FlinkHepProgram.scala", "38-68"),
    "volcano-program": (PROG + "FlinkVolcanoProgram.scala", "38-96"),
    "decorrelate-program": (PROG + "FlinkDecorrelateProgram.scala", "38-98"),
    "time-indicator-program": (PROG + "FlinkRelTimeIndicatorProgram.scala", "31-37"),
    "calcite-config": (PL + "calcite/CalciteConfig.scala", "52-64"),
    "get-calcite-config": (PLJ + "utils/TableConfigUtils.java", "90-95"),
    "flink-context": (PL + "calcite/FlinkContext.scala", "27-50"),
    "optimize-context": (PROG + "FlinkOptimizeContext.scala", "24-35"),
    "stream-context": (PROG + "StreamOptimizeContext.scala", "25-36"),
    "batch-context": (PROG + "BatchOptimizeContext.scala", "21"),
    "unwrap-context": (PLJ + "utils/ShortcutUtils.java", "94-100"),
    # rule sets and logical rules
    "rs-subquery": (RULES + "FlinkStreamRuleSets.scala", "34-47"),
    "rs-temporal": (RULES + "FlinkStreamRuleSets.scala", "53-66"),
    "rs-decorrelate": (RULES + "FlinkStreamRuleSets.scala", "68-71"),
    "rs-default": (RULES + "FlinkStreamRuleSets.scala", "73-134"),
    "rs-filter": (RULES + "FlinkStreamRuleSets.scala", "137-149"),
    "rs-predicate": (RULES + "FlinkStreamRuleSets.scala", "151-189"),
    "rs-project": (RULES + "FlinkStreamRuleSets.scala", "191-212"),
    "rs-join-reorder": (RULES + "FlinkStreamRuleSets.scala", "214-228"),
    "rs-logical": (RULES + "FlinkStreamRuleSets.scala", "230-337"),
    "rs-logical-rewrite": (RULES + "FlinkStreamRuleSets.scala", "339-417"),
    "rs-physical": (RULES + "FlinkStreamRuleSets.scala", "419-482"),
    "rs-physical-rewrite": (RULES + "FlinkStreamRuleSets.scala", "484-506"),
    "subquery-remove-rule": (RULES + "logical/FlinkSubQueryRemoveRule.scala", "50-54"),
    "subquery-remove-filter": (RULES + "logical/FlinkSubQueryRemoveRule.scala", "471-476"),
    "filter-join-rule": (PLJ + "plan/rules/logical/FlinkFilterJoinRule.java", "79-85"),
    "filter-into-join": (PLJ + "plan/rules/logical/FlinkFilterJoinRule.java", "499-541"),
    "filter-project-transpose": (PLJ + "plan/rules/logical/FlinkFilterProjectTransposeRule.java", "34-61"),
    "project-merge-rule": (PLJ + "plan/rules/logical/FlinkProjectMergeRule.java", "29-47"),
    "rank-rule-base": (RULES + "logical/FlinkLogicalRankRule.scala", "39-41"),
    "rank-rule-match": (RULES + "logical/FlinkLogicalRankRule.scala", "152-208"),
    "rank-rule-object": (RULES + "logical/FlinkLogicalRankRule.scala", "268-270"),
    "calc-converter": (PL + "plan/nodes/logical/FlinkLogicalCalc.scala", "53-68"),
    "join-reorder-rule": (PLJ + "plan/rules/logical/FlinkJoinReorderRule.java", "34-55"),
    "join-reorder-dispatch": (PLJ + "plan/rules/logical/FlinkJoinReorderRule.java", "78-91"),
    # physical phase
    "conventions": (PL + "plan/nodes/FlinkConventions.scala", "27-54"),
    "physical-calc-rule": (PHYS + "StreamPhysicalCalcRule.scala", "35-60"),
    "physical-agg-rule": (PHYS + "StreamPhysicalGroupAggregateRule.scala", "55-78"),
    "physical-rank-rule": (PHYS + "StreamPhysicalRankRule.scala", "35-77"),
    "join-rule-base": (PHYS + "StreamPhysicalJoinRuleBase.scala", "38-44"),
    "join-rule-convert": (PHYS + "StreamPhysicalJoinRuleBase.scala", "76-79"),
    "expand-conversion-rule": (RULES + "physical/FlinkExpandConversionRule.scala", "33-55"),
    "satisfy-distribution": (RULES + "physical/FlinkExpandConversionRule.scala", "106-146"),
    "stream-exchange": (PL + "plan/nodes/physical/stream/StreamPhysicalExchange.scala", "29-54"),
    "scan-rule": (PHYS + "StreamPhysicalTableSourceScanRule.scala", "67-91"),
    "watermark-transpose-rule": (PLJ + "plan/rules/physical/stream/WatermarkAssignerChangelogNormalizeTransposeRule.java", "65-148"),
    "watermark-transpose-operands": (PLJ + "plan/rules/physical/stream/WatermarkAssignerChangelogNormalizeTransposeRule.java", "387-437"),
    "changelog-inference": (PROG + "FlinkChangelogModeInferenceProgram.scala", "43-86"),
    "changelog-rank-strategy": (PROG + "FlinkChangelogModeInferenceProgram.scala", "776-796"),
    "minibatch-init": (PROG + "FlinkMiniBatchIntervalTraitInitProgram.scala", "24-32"),
    "minibatch-infer-rule": (PHYS + "MiniBatchIntervalInferRule.scala", "46-49"),
    "minibatch-infer-onmatch": (PHYS + "MiniBatchIntervalInferRule.scala", "63-145"),
    "two-stage-agg-rule": (PHYS + "TwoStageOptimizedAggregateRule.scala", "53-66"),
    "two-stage-agg-onmatch": (PHYS + "TwoStageOptimizedAggregateRule.scala", "96-145"),
    "planner-context": (PLJ + "delegation/PlannerContext.java", "127-135"),
    "stream-trait-defs": (DELEG + "StreamPlanner.scala", "67-75"),
    "stream-processors": (DELEG + "StreamPlanner.scala", "79"),
    "batch-join-rewrite": (PROG + "FlinkBatchProgram.scala", "219-240"),
    "physical-window-agg-rule": (PHYS + "StreamPhysicalGroupWindowAggregateRule.scala", "55-70"),
    "to-exec-graph": (DELEG + "PlannerBase.scala", "337-358"),
    "exec-graph-generator": (PLJ + "plan/nodes/exec/ExecNodeGraphGenerator.java", "51-82"),
    "stream-explain": (DELEG + "StreamPlanner.scala", "95-158"),
    "tree-writer": (PL + "plan/utils/RelTreeWriterImpl.scala", "89-95"),
    "get-digest": (PL + "plan/utils/FlinkRelOptUtil.scala", "193-210"),
    "minibatch-options": (API + "config/ExecutionConfigOptions.java", "394-397"),
    # batch mode (read from the source only; batch mode was not run)
    "batch-program": (PROG + "FlinkBatchProgram.scala", "46-300"),
    "batch-program-tail": (PROG + "FlinkBatchProgram.scala", "262-297"),
    "batch-trait-defs": (DELEG + "BatchPlanner.scala", "63-68"),
    "batch-processors": (DELEG + "BatchPlanner.scala", "72-85"),
    "batch-rulesets": (RULES + "FlinkBatchRuleSets.scala", "375-444"),
    "batch-explain": (DELEG + "BatchPlanner.scala", "102-138"),
    # classes shown in the class diagrams
    "flink-rel-node": (PL + "plan/nodes/FlinkRelNode.scala", "31"),
    "flink-logical-rel": (PL + "plan/nodes/logical/FlinkLogicalRel.scala", "23"),
    "flink-physical-rel": (PL + "plan/nodes/physical/FlinkPhysicalRel.scala", "27-40"),
    "physical-translate": (PL + "plan/nodes/physical/FlinkPhysicalRel.scala", "52-65"),
    "stream-physical-rel": (PL + "plan/nodes/physical/stream/StreamPhysicalRel.scala", "23-27"),
    "rank-node": (PL + "plan/nodes/calcite/Rank.scala", "64-74"),
    "flink-logical-rank": (PL + "plan/nodes/logical/FlinkLogicalRank.scala", "40-60"),
    "group-builder": (PROG + "FlinkGroupProgram.scala", "84-105"),
    "hep-ruleset-builder": (PROG + "FlinkHepRuleSetProgram.scala", "132-171"),
    "hep-program-apply": (PROG + "FlinkHepProgram.scala", "83-96"),
    "volcano-builder": (PROG + "FlinkVolcanoProgram.scala", "100-121"),
    "scan-rule-decl": (PHYS + "StreamPhysicalTableSourceScanRule.scala", "42-56"),
    "normalize-node": (PL + "plan/nodes/physical/stream/StreamPhysicalChangelogNormalize.scala", "39-46"),
    "calc-node": (PL + "plan/nodes/physical/stream/StreamPhysicalCalcBase.scala", "29-36"),
    "agg-node": (PL + "plan/nodes/physical/stream/StreamPhysicalGroupAggregateBase.scala", "47-55"),
    "csg-class": (PL + "plan/optimize/CommonSubGraphBasedOptimizer.scala", "58-66"),
    "batch-decorrelate": (PROG + "FlinkBatchProgram.scala", "116"),
    "batch-default-rewrite": (RULES + "FlinkBatchRuleSets.scala", "93-125"),
    "batch-rank-rules": (RULES + "FlinkBatchRuleSets.scala", "282-287"),
    "batch-logical-opt": (RULES + "FlinkBatchRuleSets.scala", "334-343"),
    "batch-logical-rewrite": (RULES + "FlinkBatchRuleSets.scala", "345-373"),
    "batch-expand": (RULES + "FlinkBatchRuleSets.scala", "53-57"),
}

CASES = [
    ("case_filter_agg", "带 HAVING 的分组聚合", "谓词拆分后下推；Exchange 与 changelogMode 的出现", "1", "2"),
    ("case_project", "两层投影加过滤", "过滤移到投影之下、投影合并；changelog 特征的推断", "1", "2"),
    ("case_filter_join", "两表连接加过滤", "过滤与投影推入连接的两个输入", "1", None),
    ("case_subquery", "IN 子查询", "子查询改写为 semi join", "1", None),
    ("case_rank", "OVER 窗口加名次过滤（Top-N）", "LogicalWindow → Rank → StreamPhysicalRank；处理策略的选定", "1", "2"),
    ("case_minibatch", "开启 mini-batch 的聚合", "MiniBatchAssigner 与两阶段聚合", "2", None),
    ("case_join_reorder_off", "三表连接，join-reorder 关闭（默认）", "11 个程序组；连接顺序不变", "1", None),
    ("case_join_reorder_on", "同一查询，join-reorder 开启", "12 个程序组；MultiJoin 与新的连接顺序", "1", None),
    ("case_blocks", "一次翻译两个写入语句，共用同一个 Table 对象", "块计划与优化后的子计划复用", "1", None),
    ("case_watermark_transpose", "upsert 流上的分组窗口聚合", "ChangelogNormalize 的来源；WatermarkAssigner 的位置调整", "2", None),
]

CASE_LINKS = {"case_filter_agg": "1-logical-optimize.html#c-filter-agg",
              "case_project": "1-logical-optimize.html#c-project",
              "case_filter_join": "1-logical-optimize.html#c-filter-join",
              "case_subquery": "1-logical-optimize.html#c-subquery",
              "case_rank": "1-logical-optimize.html#c-rank",
              "case_minibatch": "2-physical-optimize.html#c-minibatch",
              "case_join_reorder_off": "1-logical-optimize.html#c-join-reorder",
              "case_join_reorder_on": "1-logical-optimize.html#c-join-reorder",
              "case_blocks": "1-logical-optimize.html#blocks",
              "case_watermark_transpose": "2-physical-optimize.html#c-watermark"}

builder = PageBuilder(root=ROOT, flink_repo=os.environ.get("FLINK_REPO", "/root/gfv/repos/flink"))

BLUE, AMBER, GREEN, WHITE = "#dbeafe", "#fef9c3", "#dcfce7", "#ffffff"

# ========================================================================================
# Diagrams
# ========================================================================================

# (key, title, lines, fill): the stream program chain in the order of FlinkStreamProgram.buildProgram.
# The bracketed numbers are those of the default chain; join_reorder is inserted only when
# table.optimizer.join-reorder-enabled is true.
CHAIN = [
    ("g0", "[0] subquery_rewrite", ["程序组：4 个 Hep 子程序",
                                    "表引用转换，子查询改写为 semi join，去掉子查询节点"], BLUE),
    ("g1", "[1] temporal_join_rewrite", ["程序组：2 个 Hep 子程序",
                                         "correlate 改写为时态表 join，再清理表扫描"], BLUE),
    ("g2", "[2] decorrelate", ["程序组：1 个 Hep 子程序 + 自定义程序 FlinkDecorrelateProgram",
                               "去相关前的固定改写，然后去相关"], WHITE),
    ("g3", "[3] default_rewrite", ["Hep：RULE_SEQUENCE，BOTTOM_UP，27 条规则",
                                   "谓词化简、表达式归约、窗口聚合改写"], BLUE),
    ("g4", "[4] predicate_pushdown", ["程序组：3 个 Hep 子程序，其中“谓词改写”重复 5 次",
                                      "过滤条件推进 join、聚合、投影；分区与过滤推入扫描；裁剪空结果"], BLUE),
    ("g5", "join_reorder（仅当 join-reorder 开启时存在，位于此处）", ["程序组：2 个 Hep 子程序",
                                                                     "先把连接树合并为 MultiJoin，再重排连接"], "#c7d2fe"),
    ("g6", "[5] project_rewrite", ["Hep：RULE_COLLECTION，BOTTOM_UP，8 条规则",
                                   "投影推进过滤与 join 的输入，合并投影，删除恒等投影"], BLUE),
    ("g7", "[6] logical", ["Volcano：79 条规则，输出特征 LOGICAL",
                           "Logical* 节点换成 FlinkLogical* 节点"], AMBER),
    ("g8", "[7] logical_rewrite", ["程序组：2 个 Hep 子程序（35 条与 8 条规则）",
                                   "水位线推入扫描、OVER 窗口识别为 Rank 等流模式改写"], BLUE),
    ("g9", "[8] time_indicator", ["自定义程序 FlinkRelTimeIndicatorProgram", "时间指示器转换"], GREEN),
    ("g10", "[9] physical", ["Volcano：47 条规则，输出特征 STREAM_PHYSICAL",
                             "FlinkLogical* 节点换成 StreamPhysical* 节点，插入 Exchange"], AMBER),
    ("g11", "[10] physical_rewrite", ["程序组：3 个 Hep 子程序 + 2 个自定义程序",
                                      "watermark 位置调整、changelog 推断、mini-batch、物理改写"], WHITE),
]


@builder.figure("program-chain")
def program_chain():
    f = Flow("svg-program-chain", "流模式的优化程序链（FlinkStreamProgram.buildProgram）")
    note_w = 330
    width = max(max(rich_width(line, 12.5) for line in lines) for _, title, lines, _ in CHAIN) + 40
    width = max(width, max(rich_width(title, 12.5) * 1.04 for _, title, _, _ in CHAIN) + 40)
    x = 20 + note_w + 40 + width / 2
    nodes, y = [], 120
    for key, title, lines, fill in CHAIN:
        n = f.node(key, lines, x, y, title=title, w=width, fill=fill)
        y = n["y"] + n["h"] + 26
        nodes.append(n)
    for a, b in zip(nodes, nodes[1:]):
        f.edge(a["key"], b["key"])
    f.c.note(20, nodes[0]["y"] - 36, ["蓝色：Hep 规则集程序；黄色：Volcano 程序；",
                                      "绿色：自定义程序；", "白色：Hep 与自定义程序组成的程序组。"], width=note_w)
    f.c.note(20, nodes[2]["y"] - 10, ["逻辑优化阶段：默认链的 [0] 到 [8]。", "输入是 Calcite 的 Logical* 节点，",
                                      "从 [6] logical 起全部是", "带 LOGICAL 约定的 FlinkLogical* 节点。"], width=note_w,
             fill="#eff6ff", stroke="#60a5fa")
    f.c.note(20, nodes[8]["y"] - 10, ["开启 join-reorder 时链上有 12 个程序组，", "深蓝色框的 join_reorder 成为 [5]，",
                                      "其后各组的序号顺延 1。"], width=note_w, fill="#f8fafc", stroke="#94a3b8")
    f.c.note(20, nodes[10]["y"] - 20, ["物理优化阶段：默认链的 [9] 与 [10]。", "输出全部是 StreamPhysical* 节点，",
                                       "并且每个节点都带有", "changelog 特征。"], width=note_w,
             fill="#eff6ff", stroke="#60a5fa")
    return f.render(left=20, right=20)


builder.uml("class-optimizer", "diagrams/class-optimizer.puml")
builder.uml("class-programs", "diagrams/class-programs.puml")
builder.uml("class-rules-logical", "diagrams/class-rules-logical.puml")
builder.uml("class-rules-physical", "diagrams/class-rules-physical.puml")
builder.uml("seq-logical", "diagrams/seq-logical.puml")
builder.uml("seq-physical", "diagrams/seq-physical.puml")
builder.uml("seq-physical-rewrite", "diagrams/seq-physical-rewrite.puml")
builder.uml("seq-hep", "diagrams/seq-hep.puml")
builder.uml("seq-volcano", "diagrams/seq-volcano.puml")
builder.uml("seq-join-reorder", "diagrams/seq-join-reorder.puml")
builder.uml("seq-block-plan", "diagrams/seq-block-plan.puml")


# ========================================================================================
# Snippets built from the probe output
# ========================================================================================

STEP_RE = re.compile(r"^(\s*)\[(\d+)\]\s+(\S+)\s*(.*)$")


def probe(text, dom_id=None):
    return '<pre class="probe"%s><code>%s</code></pre>' % (
        ' id="%s"' % dom_id if dom_id else "", esc(text))


def replay_steps(case):
    """The `groups` section of a case -> list of steps in printing order.

    A step is a dict with the bracketed index, the sub-program path, the description, the kind of
    program, the result ("CHANGED" or "unchanged"; None for a group header) and the plan lines.
    """
    steps = []
    for line in case["groups"].splitlines():
        if line.startswith("--"):
            continue
        m = STEP_RE.match(line)
        if m:
            depth, idx, name, rest = len(m.group(1)) // 4, m.group(2), m.group(3), m.group(4)
            result = None
            for tag in ("-> CHANGED", "-> unchanged"):
                if rest.endswith(tag):
                    result, rest = tag[3:], rest[:-len(tag)].strip()
            km = re.match(r"\[(.*?)\]\s+(.*)$", rest)
            description, kind = (km.group(1), km.group(2)) if km else (None, rest)
            path = name.split(".", 1)[1].replace("@", ".") if "." in name else ""
            steps.append({"id": ".".join(p for p in (idx, path) if p), "idx": idx, "depth": depth,
                          "name": name, "header": line.strip(), "description": description,
                          "kind": kind, "result": result, "plan": []})
        elif steps:
            steps[-1]["plan"].append(line)
    return steps


def kind_text(kind):
    m = re.match(r"HEP ruleset\(executionType=(\w+), matchOrder=(\w+), rules=(\d+)\)$", kind)
    if m:
        return "Hep 规则集：%s，%s，%s 条规则" % m.groups()
    m = re.match(r"VOLCANO ruleset\(rules=(\d+), requiredOutputTraits=\[(\w+)\]\)$", kind)
    if m:
        return "Volcano：%s 条规则，输出特征 %s" % m.groups()
    m = re.match(r"CUSTOM (\w+)$", kind)
    if m:
        return "自定义程序 %s" % m.group(1)
    m = re.match(r"GROUP\(iterations=(\d+), sub-programs=(\d+)\)$", kind)
    if m:
        return "程序组：重复 %s 次，%s 个子程序" % m.groups()
    raise SystemExit("unknown program kind in the probe output: %s" % kind)


def badge(result):
    return "计划改变" if result == "CHANGED" else "不变"


def drop_repeated_iterations(steps):
    """Iterations 2..n of a repeated sub-group are left out when none of their steps changes the
    plan. Returns the remaining steps and the number of iterations."""
    iterations = {}
    for step in steps:
        if "@" in step["name"]:
            iterations.setdefault(step["name"].rsplit("@", 1)[1], []).append(step)
    if len(iterations) < 2:
        return steps, 1
    shape = lambda group: [(s["name"].rsplit("@", 1)[0], s["result"], s["kind"]) for s in group]
    later = [step for n, group in iterations.items() if n != "1" for step in group]
    if any(step["result"] != "unchanged" for step in later):
        return steps, 1
    return [s for s in steps if "@" not in s["name"] or s["name"].endswith("@1")], len(iterations)


@builder.snippet("p")
def section(arg, demo):
    case_name, _, section_name = arg.partition(":")
    return probe(demo[case_name][section_name])


@builder.snippet("bl")
def block_lines(arg, demo):
    case_name, _, section_name = arg.partition(":")
    lines = [l for l in demo[case_name][section_name].splitlines()
             if l.startswith("--") or "sink blocks:" in l or "sink block " in l or "child block " in l]
    return probe("\n".join(lines))


@builder.snippet("steps")
def steps_table(arg, demo):
    out = ["<table class=\"grid steps\" id=\"steps-%s\"><thead><tr><th>回放步骤</th><th>子程序</th>"
           "<th>执行方式</th><th>结果</th></tr></thead><tbody>" % arg]
    steps, repeated = drop_repeated_iterations(replay_steps(demo[arg]))
    for step in steps:
        pad = "&nbsp;" * 4 * step["depth"]
        label = "[%s] %s" % (step["idx"], step["name"])
        kind = kind_text(step["kind"])
        if step["result"] is None:
            if repeated > 1 and kind.startswith("程序组：重复 %d 次" % repeated):
                kind += "（第 2 到 %d 次重复都不改变计划，表中省略）" % repeated
            out.append("<tr class=\"group\"><td>%s%s</td><td></td><td>%s</td><td></td></tr>" % (
                pad, esc(label), esc(kind)))
        else:
            description = "" if step["description"] == "program" else step["description"]
            out.append("<tr><td>%s%s</td><td>%s</td><td>%s</td><td><span class=\"res %s\">%s</span></td></tr>" % (
                pad, esc(label), esc(description or ""), esc(kind),
                "changed" if step["result"] == "CHANGED" else "same", badge(step["result"])))
    out.append("</tbody></table>")
    out.append("<p class=\"meta\">步骤编号与探针输出一致：方括号里是程序组在链上的序号，后面是组内子程序的路径，"
               "<code>@n</code> 是“谓词改写”子组的第 n 次重复。原始输出见 <code>demo-out/demo-output.txt</code> 中该案例的 "
               "<code>groups</code> 一节。</p>")
    return "\n".join(out)


@builder.snippet("pg")
def step_plan(arg, demo):
    case_name, _, step_id = arg.partition(":")
    for step in replay_steps(demo[case_name]):
        if step["id"] == step_id:
            if not step["plan"]:
                raise SystemExit("step %s of %s printed no plan" % (step_id, case_name))
            return probe("\n".join([step["header"]] + step["plan"]),
                         dom_id="pg-%s-%s" % (case_name, step_id))
    raise SystemExit("unknown replay step %s in %s" % (step_id, case_name))


@builder.snippet("rules")
def rule_entry(arg, demo):
    case_name, _, n = arg.partition(":")
    entries, cur = [], None
    for line in demo[case_name]["rules"].splitlines():
        if line.startswith("--"):
            continue
        if re.match(r"^\[\d+\] \S+\s+HEP ruleset\(", line):
            cur = [line.strip()]
            entries.append(cur)
        elif cur is not None:
            cur.append(line)
    return probe("\n".join(entries[int(n)]), dom_id="rules-%s-%s" % (case_name, n))


@builder.snippet("rc")
def replay_check(arg, demo):
    text = demo[arg]["replay_check"]
    if not text.endswith("true"):
        raise SystemExit("replay check of %s is not true: %s" % (arg, text))
    return "<p class=\"meta\">%s</p>" % esc(text)


@builder.snippet("cases")
def case_table(arg, demo):
    out = ["<table class=\"grid\"><thead><tr><th>案例</th><th>查询</th><th>用来说明</th>"
           "<th>证据所在页面</th></tr></thead><tbody>"]
    for name, title, shows, p1, p2 in CASES:
        pages = "、".join(p for p in (p1, p2) if p)
        out.append("<tr><td><code>%s</code></td><td>%s</td><td>%s</td>"
                   "<td><a href=\"%s\">第 %s 页</a></td></tr>" % (name, esc(title), esc(shows), CASE_LINKS[name], pages))
    out.append("</tbody></table>")
    return "\n".join(out)


@builder.snippet("a")
def anchor(arg, demo):
    path, lines = ANCHORS[arg]
    return builder.snippet_html("src:%s:%s" % (path, lines))


if __name__ == "__main__":
    sys.exit(0 if builder.build(sys.argv[1:]) else 1)
