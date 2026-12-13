#!/usr/bin/env python3
"""Generates the diagrams and fills the generated blocks of the pages.

    python3 tools/build.py            # rewrite every marked block of every page
    python3 tools/build.py NAME ...   # redraw only these diagrams
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.environ.get("SKILL_SCRIPTS", '/root/gfv/skills/flink-operator-html-analysis/scripts'))

from pagebuild import PageBuilder, esc, pre  # noqa: E402
from svgkit import Flow, rich_width  # noqa: E402,F401

builder = PageBuilder(root=ROOT, flink_repo=os.environ.get("FLINK_REPO", '/root/gfv/repos/flink'))

P = "flink-table/flink-table-planner/src/main/"
S = "flink-streaming-java/src/main/java/org/apache/flink/streaming/"
C = "flink-clients/src/main/java/org/apache/flink/client/"
API = "flink-table/flink-table-api-java/src/main/java/org/apache/flink/table/"
RT = "flink-runtime/src/main/java/org/apache/flink/runtime/"

EXT = "external"


@builder.snippet("probe")
def probe(arg, demo):
    """probe:<case>:<section> -> the artifact of one stage, printed by verify/PipelineProbe.java."""
    case_name, _, section = arg.partition(":")
    text = demo[case_name].get(section, "")
    return "<pre class=\"probe\"><code>%s</code></pre>" % esc(text) if text else "<p class=\"meta\">（这一阶段没有产出，见下方说明。）</p>"


@builder.snippet("probedata")
def probedata(arg, demo):
    """probedata:<case> -> the sections of one case as JSON, read by assets/stages.js."""
    import json
    payload = json.dumps({k: v for k, v in demo[arg].items() if k != "sql"}, ensure_ascii=False)
    return '<script id="data-probe" type="application/json">%s</script>' % payload.replace("</", "<\\/")


# ----------------------------------------------------------------------------------------
# overview
# ----------------------------------------------------------------------------------------

@builder.figure("pipeline-overview")
def pipeline_overview():
    f = Flow("svg-pipeline-overview", "一条 SQL 语句变成作业的八个阶段（原生 Flink 1.19，流模式）")
    stages = [
        ("s1", "阶段 1：SQL → AST", ["`ParserImpl.parse` 调用 `CalciteParser.parseSqlList`", "产物：SqlNode 树，只含语法结构，未校验"], None),
        ("s2", "阶段 2：AST → Operation", ["`SqlNodeToOperationConversion.convert` 校验 SqlNode", "产物：Operation，查询语句此时已带有 RelNode"], None),
        ("s3", "阶段 3：Operation → RelNodes", ["`PlannerBase.translateToRel`", "产物：以 LogicalSink 为根的逻辑计划"], None),
        ("s4", "阶段 4：RelNodes → OptimizedRelNodes", ["`StreamCommonSubGraphBasedOptimizer` 与程序链", "产物：StreamPhysicalRel 计划"], None),
        ("s5", "阶段 5：OptimizedRelNodes → ExecNodeGraph", ["`ExecNodeGraphGenerator`", "产物：可序列化的 ExecNode 图"], None),
        ("s6", "阶段 6：ExecNodeGraph → Transformations", ["`StreamPlanner.translateToPlan`", "产物：Transformation 树，算子工厂已生成"], None),
        ("s7", "阶段 7：Transformations → StreamGraph", ["`StreamGraphGenerator`", "产物：StreamNode 与 StreamEdge 组成的图"], None),
        ("s8", "阶段 8：StreamGraph → JobGraph", ["`StreamingJobGraphGenerator`", "产物：链化后的 JobVertex 与中间数据集"], None),
    ]
    nodes, nx, nw = flow_column(f, stages, 66, 24)
    for a, b in zip(nodes, nodes[1:]):
        f.edge(a["key"], b["key"])
    f.c.note(nx, nodes[0]["y"] - 40, ["前六个阶段属于 Table 层。", "EXPLAIN 输出的三个计划分别来自", "第 3、4、5 阶段的产物。"], width=nw)
    f.c.note(nx, nodes[6]["y"] - 40, ["第 7、8 阶段属于 DataStream 层：", "StreamGraph 在构造 Pipeline 时生成，", "JobGraph 在提交作业（executeAsync）时", "由执行器生成。JobGraph 随后提交给集群，", "由 JobMaster 展开成 ExecutionGraph。"], width=nw)
    return f.render(left=20, right=20)


# ----------------------------------------------------------------------------------------
# stage 1: SQL -> AST
# ----------------------------------------------------------------------------------------

def flow_column(f, specs, y0, gap, note_width=340):
    """Stack flow nodes with one common width, to the right of a column for notes.

    A spec is (key, title, lines, fill). Returns (nodes, note_x, note_width).
    """
    width = max(max(rich_width(line, 12.5) for line in lines) for _, _, lines, _ in specs) + 40
    width = max(width, max(rich_width(title, 12.5) * 1.04 for _, title, _, _ in specs) + 40)
    x = 20 + note_width + 40 + width / 2
    y = y0
    nodes = []
    for key, title, lines, fill in specs:
        n = f.node(key, lines, x, y, title=title, w=width, fill=fill or "#ffffff")
        y = n["y"] + n["h"] + gap
        nodes.append(n)
    return nodes, 20, note_width






# ----------------------------------------------------------------------------------------
# stage 2: AST -> Operation
# ----------------------------------------------------------------------------------------





# ----------------------------------------------------------------------------------------
# stage 3: Operation -> RelNodes
# ----------------------------------------------------------------------------------------





# ----------------------------------------------------------------------------------------
# stage 4: optimize
# ----------------------------------------------------------------------------------------



@builder.figure("flow-optimize-programs")
def flow_optimize_programs():
    f = Flow("svg-optimize-programs", "流模式的优化程序链（FlinkStreamProgram.buildProgram）")
    groups = [
        ("g0", "SUBQUERY_REWRITE", ["表引用改写、子查询改写为半连接、子查询展开"], None),
        ("g1", "TEMPORAL_JOIN_REWRITE", ["correlate 转为时态表 join；", "应用 EnumerableToLogicalTableScan 规则"], None),
        ("g1b", "DECORRELATE", ["去相关：PRE_DECORRELATION_RULES 与 FlinkDecorrelateProgram"], None),
        ("g2", "DEFAULT_REWRITE", ["DEFAULT_REWRITE_RULES：默认的逻辑改写"], None),
        ("g3", "PREDICATE_PUSHDOWN", ["谓词改写；分区与过滤条件下推到 TableScan；裁剪空结果"], None),
        ("g4", "JOIN_REORDER（可配置开关）", ["先合并为 MultiJoin，再做 join 重排"], None),
        ("g5", "PROJECT_REWRITE", ["PROJECT_RULES：投影整理与列裁剪"], None),
        ("g6", "LOGICAL（Volcano）", ["LOGICAL_OPT_RULES，输出 trait 为 FlinkConventions.LOGICAL"], "#fefce8"),
        ("g7", "LOGICAL_REWRITE 与 TIME_INDICATOR", ["LOGICAL_REWRITE 规则（如识别 Top-N）；时间指示器转换"], None),
        ("g8", "PHYSICAL（Volcano）", ["PHYSICAL_OPT_RULES，输出 trait 为 STREAM_PHYSICAL"], "#fefce8"),
        ("g9", "PHYSICAL_REWRITE", ["watermark 下移、changelog 推断、mini-batch、物理改写"], None),
    ]
    nodes, nx, nw = flow_column(f, groups, 66, 20)
    for a, b in zip(nodes, nodes[1:]):
        f.edge(a["key"], b["key"])
    f.c.note(nx, nodes[0]["y"] - 40, ["黄色：Volcano 程序，按代价搜索；", "其余：Hep 程序，", "或直接改写计划的自定义程序。"], width=nw)
    f.c.note(nx, nodes[7]["y"] - 40, ["LOGICAL 把 Calcite 的 Logical* 节点", "换成 FlinkLogical* 节点；", "PHYSICAL 再换成 StreamPhysical* 节点。"], width=nw)
    return f.render(left=20, right=20)




# ----------------------------------------------------------------------------------------
# stage 5: ExecNodeGraph
# ----------------------------------------------------------------------------------------





# ----------------------------------------------------------------------------------------
# stage 6: ExecNodeGraph -> Transformations
# ----------------------------------------------------------------------------------------





# ----------------------------------------------------------------------------------------
# stage 7: Transformations -> StreamGraph
# ----------------------------------------------------------------------------------------





# ----------------------------------------------------------------------------------------
# stage 8: StreamGraph -> JobGraph
# ----------------------------------------------------------------------------------------



@builder.figure("flow-jobgraph-steps")
def flow_jobgraph_steps():
    f = Flow("svg-jobgraph-steps", "StreamingJobGraphGenerator.createJobGraph 的步骤")
    steps = [
        ("k0", "1. 生成算子哈希", ["`StreamGraphHasherV2` 为每个算子生成确定性的哈希，", "哈希决定算子在恢复时的状态归属。"], None),
        ("k1", "2. 链化：setChaining 与 createChain", ["从每个 source 出发沿出边递归向下，逐条出边判断能否链化；", "链头节点生成一个 JobVertex，其余节点只生成 StreamConfig。"], "#fefce8"),
        ("k2", "3. 设置输出", ["算子级与顶点级的 NonChainedOutput，描述经过网络传输的输出；", "顶点级输出设置时调用 `connect`，用 IntermediateDataSet 与 JobEdge", "连接 JobVertex，按分区器是否 pointwise 选 POINTWISE 或 ALL_TO_ALL。"], None),
        ("k3", "4. setPhysicalEdges", ["把 `connect` 记录的物理边按下游顶点归并，", "写入该顶点 StreamConfig 的 `setInPhysicalEdges`。"], None),
        ("k4", "5. 槽共享与协同定位", ["`setSlotSharingAndCoLocation`：", "同一个槽共享组的顶点可以共用 slot。"], None),
        ("k5", "6. 内存与 checkpoint", ["`setManagedMemoryFraction`、`configureCheckpointing`，", "再写入 ExecutionConfig 与作业配置。"], None),
        ("k6", "7. 序列化 StreamConfig", ["并行序列化每个顶点的算子工厂与链内配置，", "JobGraph 随后交给执行器提交。"], None),
    ]
    nodes, nx, nw = flow_column(f, steps, 66, 22)
    for a, b in zip(nodes, nodes[1:]):
        f.edge(a["key"], b["key"])
    f.c.note(nx, nodes[1]["y"] - 40, ["链化是这一阶段的核心决策。", "只有 Forward 分区、", "同一槽共享组、且算子允许链化时，", "上下游才会合并进同一个 JobVertex。"], width=nw)
    return f.render(left=20, right=20)



# ----------------------------------------------------------------------------------------
# UML diagrams: drawn with draw.io (diagrams/<name>.drawio) and exported to diagrams/<name>.svg
# by tools/export_drawio.sh; the build only reads the export and prepares it for inlining.
# ----------------------------------------------------------------------------------------

UML = ["class-stage%d" % i for i in range(1, 9)] + ["seq-stage%d" % i for i in range(1, 9)]


def drawio_svg(name):
    path = os.path.join(ROOT, "diagrams", name + ".svg")
    svg = re.sub(r"^\s*<\?xml[^>]*\?>\s*(<!DOCTYPE[^>]*>)?\s*", "", open(path, encoding="utf-8").read())
    if "class=" not in svg.split(">", 1)[0]:
        svg = svg.replace("<svg ", '<svg class="diagram-svg drawio-svg" ', 1)
    return svg


for _name in UML:
    builder.figure(_name)(lambda name=_name: drawio_svg(name))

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


if __name__ == "__main__":
    ok = builder.build(sys.argv[1:])
    if not sys.argv[1:]:
        print("figures using the full window width: switched %d" % tag_wide_figures())
    sys.exit(0 if ok else 1)
