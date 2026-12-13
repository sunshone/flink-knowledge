#!/usr/bin/env python3
"""Legacy: the UML diagrams of this project drawn with svgkit, kept for reference only.

The class and sequence diagrams are now drawn with draw.io (diagrams/*.drawio); tools/build.py no
longer uses this file. Running it as a script would write the old svgkit diagrams back into the pages.

Original description: generates the diagrams and fills the generated blocks of the pages.

    python3 tools/build.py            # rewrite every marked block of every page
    python3 tools/build.py NAME ...   # redraw only these diagrams
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.environ.get("SKILL_SCRIPTS", '/root/gfv/skills/flink-operator-html-analysis/scripts'))

from pagebuild import PageBuilder, esc, pre  # noqa: E402
from svgkit import ClassDiagram, Flow, Sequence, UmlClass, frame, grid, rich_width, row, tree  # noqa: E402,F401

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


@builder.figure("class-stage1")
def class_stage1():
    d = ClassDiagram("svg-class-stage1", "阶段 1 类图：SQL 文本如何变成 SqlNode")
    env = UmlClass("TableEnvironmentImpl", ["planner: Planner"], ["executeSql(statement)", "explainSql(statement, format, details)"])
    planner = UmlClass("Planner", [], ["getParser(): Parser", "translate(modifyOperations)", "explain(operations, ...)"], kind="interface")
    base = UmlClass("PlannerBase (abstract)", ["parserFactory", "parser", "currentDialect"], ["getParser()"], kind="abstract")
    parser = UmlClass("Parser", [], ["parse(statement): List<Operation>"], kind="interface")
    impl = UmlClass("ParserImpl", ["catalogManager", "validatorSupplier", "calciteParserSupplier"], ["parse(statement)"])
    factory = UmlClass("ParserFactory", [], ["create(context): Parser"], kind="interface")
    default_factory = UmlClass("DefaultParserFactory", [], ["create(context)"], kind="object")
    calcite = UmlClass("CalciteParser", ["config: SqlParser.Config"], ["parse(sql): SqlNode", "parseSqlList(sql): SqlNodeList"])
    extended = UmlClass("ExtendedParser", [], ["parse(statement): Optional<Operation>"], kind="object")
    sql_parser = UmlClass("SqlParser (Calcite)", [], ["create(sql, config)", "parseStmtList()"], kind=EXT)
    node = UmlClass("SqlNode (Calcite, abstract)", ["kind: SqlKind"], ["getKind()", "toSqlString()"], kind=EXT)
    call = UmlClass("SqlCall", ["operator", "operandList"], [], kind=EXT)
    ident = UmlClass("SqlIdentifier", ["names"], [], kind=EXT)
    literal = UmlClass("SqlLiteral", ["value"], [], kind=EXT)
    nodelist = UmlClass("SqlNodeList", [], ["getList()"], kind=EXT)
    width = grid(d, [
        [(env, 60), (planner, 210), (base, 350)],
        [(parser, 60), (impl, 200), (factory, 380), (default_factory, 470)],
        [(calcite, 200), (extended, 340)],
        [(sql_parser, 60), (node, 210)],
        [(call, 480)], [(ident, 480)], [(literal, 480)], [(nodelist, 480)],
    ]) + 20
    d.edge(env, planner, kind="assoc", a="bottom", b="top", label="getPlanner()")
    d.edge(base, planner, a="top", b="bottom")
    d.edge(impl, parser, a="top", b="bottom")
    d.edge(default_factory, factory, a="top", b="bottom")
    d.edge(base, impl, kind="create", a="right", b="left", ta=0.7, tb=0.5, label="getParser() 创建一次并缓存", tlabel=0.5, dy=-5)
    d.edge(default_factory, impl, kind="create", a="right", b="left", ta=0.5, tb=0.8)
    d.edge(impl, calcite, kind="dep", a="right", b="left", ta=0.3, tb=0.3, label="calciteParserSupplier")
    d.edge(impl, extended, kind="dep", a="right", b="left", ta=0.7, tb=0.5, label="先尝试解析命令")
    d.edge(calcite, sql_parser, kind="dep", a="right", b="left", label="SqlParser.create(sql, config)")
    d.edge(sql_parser, node, kind="dep", a="bottom", b="top", label="parseStmtList() 的元素类型", tlabel=0.5, dx=8, dy=4,
           label_anchor="start")
    tree(d, node, [call, ident, literal, nodelist], 445)
    return d.render(width, 600)


@builder.figure("seq-stage1")
def seq_stage1():
    s = Sequence("svg-seq-stage1", "阶段 1 时序：SQL → AST")
    s.p("client", "Client", "用户程序")
    s.p("env", "TableEnvironmentImpl", "table-api-java")
    s.p("base", "PlannerBase", "planner")
    s.p("impl", "ParserImpl", "planner")
    s.p("ext", "ExtendedParser", "命令解析")
    s.p("cp", "CalciteParser", "planner")
    s.p("sp", "SqlParser", "Calcite")
    s.msg("client", "env", "`executeSql(\"INSERT INTO bh_sink SELECT ...\")`")
    s.msg("env", "base", "`getPlanner().getParser()`")
    s.ret("base", "env", "`ParserImpl`（按 SQL 方言缓存）")
    s.msg("env", "impl", "`parse(statement)`")
    s.msg("impl", "ext", "`EXTENDED_PARSER.parse(statement)`")
    s.ret("ext", "impl", "`Optional.empty()`")
    s.note("ext", ["SET、RESET、CLEAR、HELP、QUIT 等命令", "在这里直接返回 Operation，", "不经过 Calcite。"])
    s.msg("impl", "cp", "`parseSqlList(statement)`")
    s.msg("cp", "sp", "`SqlParser.create(sql, config)`")
    s.ret("sp", "cp", "`SqlParser`")
    s.msg("cp", "sp", "`parseStmtList()`")
    s.ret("sp", "cp", "`SqlNodeList`（未校验）")
    s.ret("cp", "impl", "`SqlNodeList`（语法错误转为 SqlParserException）")
    s.self_("impl", "`checkArgument(parsed.size() == 1, \"only single statement supported\")`")
    s.note(("impl", "cp"), ["此时尚未检查表和列是否存在。", "校验在下一阶段完成。"])
    return s.render()


# ----------------------------------------------------------------------------------------
# stage 2: AST -> Operation
# ----------------------------------------------------------------------------------------

@builder.figure("class-stage2")
def class_stage2():
    d = ClassDiagram("svg-class-stage2", "阶段 2 类图：校验 SqlNode 并生成 Operation")
    op = UmlClass("Operation", [], ["asSummaryString()"], kind="interface")
    query = UmlClass("QueryOperation", [], ["getResolvedSchema()", "getChildren()"], kind="interface")
    pq = UmlClass("PlannerQueryOperation", ["calciteTree: RelNode"], ["getCalciteTree()"])
    modify = UmlClass("ModifyOperation", [], ["getChild(): QueryOperation"], kind="interface")
    sink = UmlClass("SinkModifyOperation", ["contextResolvedTable", "dynamicOptions"], ["getChild()", "getDynamicOptions()"])
    executable = UmlClass("ExecutableOperation", [], ["execute(ctx)"], kind="interface")
    create = UmlClass("CreateTableOperation", ["catalogTable: CatalogTable", "tableIdentifier"], ["getCatalogTable()", "getTableIdentifier()"])
    conv = UmlClass("SqlNodeToOperationConversion", ["flinkPlanner", "catalogManager"], ["convert(planner, catalogManager, sqlNode)", "convertValidatedSqlNode(...)", "convertSqlInsert(...)"])
    planner = UmlClass("FlinkPlannerImpl", ["validator"], ["validate(sqlNode): SqlNode", "rel(validatedSqlNode): RelRoot"])
    validator = UmlClass("SqlValidator / SqlToRelConverter", [], ["validate(sqlNode)", "convertQuery(sqlNode)"], kind=EXT)
    convs = UmlClass("SqlNodeConverters", ["CLASS_CONVERTERS", "SQLKIND_CONVERTERS"], ["convertSqlNode(node, context)"], kind="object")
    qc = UmlClass("SqlQueryConverter", [], ["convertSqlNode(node, context)"])
    sc = UmlClass("SqlNodeConverter", [], ["supportedSqlKinds()", "convertSqlNode(node, context)"], kind="interface")
    width = grid(d, [
        [(op, 60), (query, 180), (pq, 300), (conv, 470), (planner, 660), (validator, 830)],
        [(modify, 180), (sink, 300), (convs, 470)],
        [(executable, 180), (create, 300), (sc, 470), (qc, 660)],
    ])
    tree(d, op, [query, modify, executable], 140, tc=[0.5, 0.5, 0.5])
    d.edge(pq, query, a="top", b="bottom")
    d.edge(sink, modify, a="top", b="bottom")
    d.edge(create, executable, a="top", b="bottom", label="经 CreateOperation 间接实现")
    d.edge(sink, pq, kind="assoc", a="left", b="right", ta=0.5, tb=0.5, label="child")
    d.edge(conv, convs, kind="dep", a="right", b="left", label="先查转换器")
    d.edge(convs, sc, kind="assoc", a="right", b="left", label="先按类、再按 SqlKind 查找")
    d.edge(qc, sc, kind="impl", a="top", b="bottom")
    d.edge(conv, planner, kind="dep", a="bottom", b="top", label="validate(sqlNode)")
    d.edge(planner, validator, kind="dep", a="bottom", b="top", label="委派给 Calcite")
    d.edge(qc, planner, kind="dep", a="left", b="right", ta=0.5, tb=0.5, label="rel(node)（经 SqlNodeConvertContext.toRelRoot）")
    return d.render(width, 1000)


@builder.figure("seq-stage2")
def seq_stage2():
    s = Sequence("svg-seq-stage2", "阶段 2 时序：AST → Operation（以 INSERT ... SELECT ... 为例）")
    s.p("impl", "ParserImpl", "planner")
    s.p("conv", "SqlNodeToOperationConversion", "planner")
    s.p("planner", "FlinkPlannerImpl", "planner")
    s.p("validator", "FlinkCalciteSqlValidator", "planner")
    s.p("convs", "SqlNodeConverters", "planner")
    s.p("qc", "SqlQueryConverter", "planner")
    s.p("ctx", "SqlNodeConvertContext", "planner")
    s.p("rel", "SqlToRelConverter", "Calcite")
    s.msg("impl", "conv", "`convert(planner, catalogManager, sqlNode)`")
    s.msg("conv", "planner", "`validate(sqlNode)`")
    s.msg("planner", "validator", "`validate(sqlNode)`")
    s.note("validator", ["检查表是否存在、列的类型、", "函数签名；为每个节点补上类型信息。", "DDL 语句不校验行类型。"])
    s.ret("validator", "planner", "validated SqlNode")
    s.ret("planner", "conv", "validated SqlNode")
    s.self_("conv", "`beforeConversion()`")
    s.msg("conv", "convs", "`convertSqlNode(validated, context)`")
    s.begin("alt", "节点是查询（SqlKind.QUERY）")
    s.msg("convs", "qc", "`convertSqlNode(node, context)`")
    s.msg("qc", "ctx", "`context.toRelRoot(node)`")
    s.msg("ctx", "planner", "`flinkPlanner.rel(sqlNode)`")
    s.msg("planner", "rel", "`convertQuery(sqlNode, false, true)`：生成 LogicalProject / Filter / TableScan")
    s.ret("rel", "planner", "`RelRoot`")
    s.ret("planner", "ctx", "`RelRoot`")
    s.ret("ctx", "qc", "`RelRoot`")
    s.ret("qc", "convs", "`new PlannerQueryOperation(relational.project(), ...)`")
    s.branch("[else] 没有转换器认领（按类、按 SqlKind 都未命中）")
    s.ret("convs", "conv", "`Optional.empty()`")
    s.end()
    s.self_("conv", "剩下的分支：`convertSqlInsert` 等方法处理 INSERT 与 DDL，`new SinkModifyOperation(contextResolvedTable, childOperation)`")
    s.ret("conv", "impl", "`Optional<Operation>`")
    s.note(("qc", "rel"), ["RelNode 在这一阶段就已生成，", "保存在 PlannerQueryOperation 中；", "第 3 阶段只是取出它，再接上 sink。"])
    return s.render()


# ----------------------------------------------------------------------------------------
# stage 3: Operation -> RelNodes
# ----------------------------------------------------------------------------------------

@builder.figure("class-stage3")
def class_stage3():
    d = ClassDiagram("svg-class-stage3", "阶段 3 类图：把 Operation 翻译成以 LogicalSink 为根的逻辑计划")
    sink_op = UmlClass("SinkModifyOperation", ["contextResolvedTable", "child: QueryOperation"], ["getChild()"])
    base = UmlClass("PlannerBase (abstract)", ["catalogManager"], ["translate(modifyOperations)", "translateToRel(modifyOperation)", "optimize(relNode)", "translateToExecNodeGraph(...)", "translateToPlan(execGraph)"], kind="abstract")
    stream = UmlClass("StreamPlanner", [], ["getOptimizer()", "translateToPlan(execGraph)"])
    batch = UmlClass("BatchPlanner", [], ["getOptimizer()", "translateToPlan(execGraph)"])
    builder = UmlClass("FlinkRelBuilder", [], ["queryOperation(query)", "push(rel)", "build(): RelNode"])
    utils = UmlClass("DynamicSinkUtils", [], ["convertSinkToRel(...)", "validateSchemaAndApplyImplicitCast(...)"], kind="object")
    logical_sink = UmlClass("LogicalSink", ["tableSink", "input"], ["create(...)"])
    legacy_sink = UmlClass("LogicalLegacySink", ["sink", "input"], ["create(...)"])
    rel = UmlClass("RelNode (Calcite)", [], ["explain()", "getInputs()"], kind=EXT)
    agg = UmlClass("LogicalAggregate / LogicalFilter / LogicalTableScan", [], [], kind=EXT)
    width = grid(d, [
        [(sink_op, 60)],
        [(base, 60), (stream, 330)],
        [(batch, 330)],
        [(builder, 60), (utils, 200), (logical_sink, 370), (rel, 520), (agg, 660)],
        [(legacy_sink, 370)],
    ])
    tree(d, base, [stream, batch], 292)
    d.edge(base, sink_op, kind="assoc", a="left", b="right", ta=0.15, tb=0.5, label="translateToRel(modifyOperation)")
    d.edge(base, builder, kind="dep", a="right", b="left", ta=0.15, tb=0.3, label="queryOperation(child).build()")
    d.edge(base, utils, kind="dep", a="right", b="left", ta=0.45, tb=0.3, label="DynamicTableSink")
    d.edge(utils, logical_sink, kind="create", a="bottom", b="top")
    d.edge(logical_sink, rel, a="bottom", b="top")
    d.edge(legacy_sink, rel, a="bottom", b="right")
    d.edge(agg, rel, a="top", b="bottom")
    return d.render(width, 780)


@builder.figure("seq-stage3")
def seq_stage3():
    s = Sequence("svg-seq-stage3", "阶段 3 时序：Operation → RelNodes")
    s.p("env", "TableEnvironmentImpl", "table-api-java")
    s.p("base", "PlannerBase", "planner")
    s.p("op", "SinkModifyOperation", "operations")
    s.p("rb", "FlinkRelBuilder", "planner")
    s.p("fu", "FactoryUtil", "factories")
    s.p("utils", "DynamicSinkUtils", "planner")
    s.msg("env", "base", "`translate([SinkModifyOperation])`")
    s.self_("base", "`beforeTranslation()`：记录翻译开始时间等上下文")
    s.self_("base", "`translateToRel(modifyOperation)`")
    s.msg("base", "op", "`getChild()`")
    s.ret("op", "base", "`PlannerQueryOperation`")
    s.msg("base", "rb", "`queryOperation(child).build()`")
    s.note("rb", ["把第 2 阶段保存在 PlannerQueryOperation 中的 RelNode 原样压入并取出。"])
    s.ret("rb", "base", "`RelNode`（LogicalAggregate ...）")
    s.self_("base", "`getTableSink(contextResolvedTable, dynamicOptions)`")
    s.msg("base", "fu", "`createDynamicTableSink(factory, identifier, table, ...)`")
    s.ret("fu", "base", "`DynamicTableSink`（与 ResolvedCatalogTable 一起包装成 Option）")
    s.msg("base", "utils", "`convertSinkToRel(relBuilder, input, sinkOperation, sink)`")
    s.self_("utils", "准备 sink（校验分区、OVERWRITE、元数据），校验查询与 sink 的列类型，必要时插入隐式 CAST")
    s.ret("utils", "base", "`LogicalSink`")
    s.note(("base", "rb"), ["translate() 随后依次执行 optimize、", "translateToExecNodeGraph、translateToPlan，", "对应第 4、5、6 阶段。"])
    return s.render()


# ----------------------------------------------------------------------------------------
# stage 4: optimize
# ----------------------------------------------------------------------------------------

@builder.figure("class-stage4")
def class_stage4():
    d = ClassDiagram("svg-class-stage4", "阶段 4 类图：优化器与程序链")
    opt = UmlClass("Optimizer (trait)", [], ["optimize(roots: Seq[RelNode])"], kind="interface")
    csg = UmlClass("CommonSubGraphBasedOptimizer (abstract)", ["NEXT_ID"], ["optimize(roots)", "doOptimize(roots)"], kind="abstract")
    stream_opt = UmlClass("StreamCommonSubGraphBasedOptimizer", ["planner: StreamPlanner"], ["doOptimize(roots)", "optimizeBlock(block)", "optimizeTree(plan, ...)"])
    batch_opt = UmlClass("BatchCommonSubGraphBasedOptimizer", ["planner: BatchPlanner"], ["doOptimize(roots)"])
    blocks = UmlClass("RelNodeBlockPlanBuilder", [], ["buildRelNodeBlockPlan(roots, config)"], kind="object")
    block = UmlClass("RelNodeBlock", ["outputNode: RelNode", "optimizedPlan", "childBlocks"], ["getPlan()", "setOptimizedPlan(plan)"])
    program = UmlClass("FlinkStreamProgram", [], ["buildProgram(tableConfig): FlinkChainedProgram"], kind="object")
    rules = UmlClass("FlinkStreamRuleSets", ["LOGICAL_OPT_RULES", "LOGICAL_REWRITE", "PHYSICAL_OPT_RULES"], [], kind="object")
    chain = UmlClass("FlinkChainedProgram", ["programNames", "programMap"], ["optimize(context)", "addLast(name, program)"])
    group = UmlClass("FlinkGroupProgram", ["programs"], ["optimize(context)"])
    hep = UmlClass("FlinkHepRuleSetProgram", ["rules", "matchOrder"], ["optimize(context)"])
    volcano = UmlClass("FlinkVolcanoProgram", ["rules", "requiredOutputTraits"], ["optimize(context)"])
    custom = UmlClass("FlinkChangelogModeInferenceProgram 等自定义程序", [], ["optimize(context)"])
    calcite = UmlClass("HepPlanner / VolcanoPlanner", [], ["规则匹配 / 代价搜索"], kind=EXT)
    width = grid(d, [
        [(opt, 60), (batch_opt, 230), (blocks, 430)],
        [(csg, 60), (stream_opt, 230), (block, 430)],
        [(program, 230), (chain, 430), (volcano, 600)],
        [(group, 230), (hep, 430)],
        [(custom, 230), (rules, 430), (calcite, 600)],
    ], gap=80)
    d.edge(csg, opt, a="left", b="right")
    tree(d, csg, [batch_opt, stream_opt], 199, tc=[0.5, 0.53])
    d.edge(stream_opt, blocks, kind="dep", a="bottom", b="top", ta=0.3, tb=0.8, label="按 sink 切块")
    d.edge(blocks, block, kind="create", a="right", b="left")
    d.edge(stream_opt, program, kind="dep", a="right", b="left", ta=0.3, tb=0.5, label="getStreamProgram（可配置替换）")
    d.edge(program, chain, kind="create", a="bottom", b="top", label="addLast(...)", label_anchor="end", dx=-6)
    d.edge(chain, group, kind="assoc", a="top", b="bottom", ta=0.8)
    d.edge(chain, hep, kind="assoc", a="right", b="left", ta=0.8, tb=0.4)
    d.edge(chain, volcano, kind="assoc", a="bottom", b="top")
    d.edge(hep, rules, kind="dep", a="right", b="left", ta=0.3, tb=0.5, label="add(ruleSet)")
    d.edge(hep, calcite, kind="dep", a="right", b="left", ta=0.8, tb=0.2)
    d.edge(volcano, calcite, kind="dep", a="right", b="left", ta=0.5, tb=0.8)
    return d.render(width, 740)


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


@builder.figure("seq-stage4")
def seq_stage4():
    s = Sequence("svg-seq-stage4", "阶段 4 时序：RelNodes → OptimizedRelNodes")
    s.p("base", "PlannerBase", "planner")
    s.p("opt", "Optimizer", "StreamCommonSubGraph...")
    s.p("blk", "RelNodeBlockPlanBuilder", "planner")
    s.p("prog", "FlinkStreamProgram", "planner")
    s.p("chain", "FlinkChainedProgram", "planner")
    s.p("program", "FlinkHepRuleSetProgram 等", "FlinkOptimizeProgram")
    s.p("calcite", "Calcite Planner", "Hep / Volcano")
    s.msg("base", "opt", "`optimize([LogicalSink])`")
    s.msg("opt", "blk", "`buildRelNodeBlockPlan(roots, tableConfig)`")
    s.ret("blk", "opt", "`Seq[RelNodeBlock]`")
    s.note("opt", ["每个 sink 一个块；多个 sink 时公共子计划只优化一次，", "更新方式与 mini-batch 参数在各块之间传播。"])
    s.msg("opt", "prog", "`buildProgram(tableConfig)`")
    s.ret("prog", "opt", "`FlinkChainedProgram`")
    s.msg("opt", "chain", "`optimize(context)`（对每个块）")
    s.begin("loop", "程序链中的每个 Program")
    s.msg("chain", "program", "`program.optimize(input, context)`")
    s.begin("alt", "Hep 程序：规则集合")
    s.msg("program", "calcite", "`FlinkHepProgram` 创建 `new HepPlanner(hepProgram)`")
    s.self_("calcite", "`setRoot(input)` 后 `findBestExp()`：按匹配顺序反复应用规则，直到没有规则再命中")
    s.ret("calcite", "program", "新的 RelNode")
    s.branch("[else] Volcano 程序：代价搜索")
    s.msg("program", "calcite", "`Programs.ofRules(rules).run(...)`")
    s.self_("calcite", "`VolcanoPlanner`：枚举等价计划，按代价选择满足 trait 的一个")
    s.ret("calcite", "program", "新的 RelNode")
    s.branch("[else] 自定义程序：直接改写计划")
    s.self_("program", "`FlinkChangelogModeInferenceProgram` 等用访问器直接改写 RelNode")
    s.end()
    s.ret("program", "chain", "新的 RelNode")
    s.end()
    s.ret("chain", "opt", "StreamPhysicalSink")
    s.ret("opt", "base", "`Seq[StreamPhysicalRel]`")
    s.note("calcite", ["结束后计划中全部是", "StreamPhysical* 节点，", "每个节点都带有 changelog 特征。"])
    return s.render()


# ----------------------------------------------------------------------------------------
# stage 5: ExecNodeGraph
# ----------------------------------------------------------------------------------------

@builder.figure("class-stage5")
def class_stage5():
    d = ClassDiagram("svg-class-stage5", "阶段 5 类图：物理计划变成 ExecNode 图")
    phys = UmlClass("FlinkPhysicalRel (trait)", [], ["translateToExecNode(isCompiled)"], kind="interface")
    sp = UmlClass("StreamPhysicalRel", [], ["requireWatermark"], kind="interface")
    bp = UmlClass("BatchPhysicalRel", [], [], kind="interface")
    calc = UmlClass("StreamPhysicalCalc", ["calcProgram: RexProgram", "outputRowType"], ["translateToExecNode()"])
    gen = UmlClass("ExecNodeGraphGenerator", ["visitedRels: IdentityHashMap"], ["generate(relNodes, isCompiled): ExecNodeGraph", "generate(rel, isCompiled): ExecNode<?>"])
    graph = UmlClass("ExecNodeGraph", ["rootNodes"], ["getRootNodes()"])
    trans = UmlClass("ExecNodeTranslator", [], ["translateToPlan(planner)"], kind="interface")
    node = UmlClass("ExecNode", [], ["getDescription()", "getInputEdges()"], kind="interface")
    edge = UmlClass("ExecEdge", ["source", "target", "shuffle", "exchangeMode"], [])
    base = UmlClass("ExecNodeBase (abstract)", ["persistedConfig", "inputEdges"], ["translateToPlan(planner)", "setInputEdges(edges)"], kind="abstract")
    sn = UmlClass("StreamExecNode", [], [], kind="interface")
    cec = UmlClass("CommonExecCalc", ["projection", "condition"], ["translateToPlanInternal(planner, config)"])
    ec = UmlClass("StreamExecCalc", [], [])
    es = UmlClass("StreamExecSink", ["tableSinkSpec（CommonExecSink）", "inputChangelogMode", "upsertMaterialize", "inputUpsertKey"], ["translateToPlanInternal(planner, config)"])
    proc = UmlClass("ExecNodeGraphProcessor", [], ["process(graph, context)"], kind="interface")
    width = grid(d, [
        [(phys, 60), (sp, 240), (bp, 340), (calc, 450)],
        [(gen, 60), (trans, 200), (node, 330), (base, 455), (cec, 610), (ec, 770)],
        [(graph, 60), (edge, 330), (sn, 455), (es, 610)],
        [(proc, 60)],
    ], left=44)
    tree(d, phys, [sp, bp], 205)
    d.edge(calc, sp, a="left", b="left", ta=0.5, tb=0.5, label="继承")
    d.edge(gen, phys, kind="dep", a="left", b="right", ta=0.3, tb=0.6, label="translateToExecNode()")
    d.edge(gen, graph, kind="create", a="right", b="left", label="new ExecNodeGraph(rootNodes)")
    d.edge(proc, graph, kind="dep", a="left", b="right", label="process(graph, context)；流模式没有注册处理器")
    d.edge(gen, edge, kind="create", a="bottom", b="top", ta=0.85, tb=0.3, label="为每个输入连接 ExecEdge", tlabel=0.5, dy=-5)
    tree(d, trans, [node], 310)
    d.edge(base, node, kind="impl", a="top", b="bottom", ta=(node.x + node.w / 2 - base.x) / base.w)
    d.edge(sn, node, kind="ext", a="left", b="right", ta=0.5, tb=0.85)
    d.edge(edge, node, kind="assoc", a="left", b="right", ta=0.25, tb=0.3, label="source / target")
    tree(d, base, [cec], 586)
    tree(d, cec, [ec], 742)
    d.edge(es, sn, kind="impl", a="top", b="bottom", ta=(sn.x + sn.w / 2 - es.x) / es.w)
    return d.render(width, 810)


@builder.figure("seq-stage5")
def seq_stage5():
    s = Sequence("svg-seq-stage5", "阶段 5 时序：OptimizedRelNodes → ExecNodeGraph")
    s.p("base", "PlannerBase", "planner")
    s.p("gen", "ExecNodeGraphGenerator", "planner")
    s.p("rel", "StreamPhysicalRel", "物理计划节点")
    s.p("node", "ExecNode", "StreamExecCalc 等")
    s.p("proc", "ExecNodeGraphProcessor", "processor")
    s.note("base", ["先检查根节点都是 FlinkPhysicalRel，否则抛出 TableException。"])
    s.msg("base", "gen", "`generate([StreamPhysicalSink], isCompiled = false)`")
    s.begin("loop", "每个物理节点（后序遍历：先输入，后自身）")
    s.self_("gen", "`visitedRels.get(rel)`：同一个 RelNode 只转换一次")
    s.msg("gen", "gen", "`generate(input)`：递归处理所有输入")
    s.msg("gen", "rel", "`translateToExecNode(isCompiled)`")
    s.msg("rel", "node", "`new StreamExecCalc(projection, condition, ...)`")
    s.ret("node", "rel", "`ExecNode`")
    s.ret("rel", "gen", "`ExecNode`")
    s.msg("gen", "node", "`setInputEdges([ExecEdge(source = input, target = this)])`")
    s.end()
    s.ret("gen", "base", "`ExecNodeGraph(rootNodes)`")
    s.msg("base", "proc", "`process(graph, context)`")
    s.note("proc", ["流模式（StreamPlanner）没有注册任何处理器；", "批模式有多个处理器，例如检测并拆解死锁、", "把多个算子合并成多输入节点、", "为缺少哈希 Exchange 的输入补充 Exchange 节点。"])
    return s.render()


# ----------------------------------------------------------------------------------------
# stage 6: ExecNodeGraph -> Transformations
# ----------------------------------------------------------------------------------------

@builder.figure("class-stage6")
def class_stage6():
    d = ClassDiagram("svg-class-stage6", "阶段 6 类图：ExecNode 翻译成 Transformation")
    base = UmlClass("ExecNodeBase (abstract)", ["transformation"], ["translateToPlan(planner)  final", "translateToPlanInternal(planner, config)  abstract"], kind="abstract")
    single = UmlClass("SingleTransformationTranslator", [], [], kind="interface")
    calc = UmlClass("CommonExecCalc", ["projection", "condition"], ["translateToPlanInternal(planner, config)"])
    config = UmlClass("ExecNodeConfig", ["tableConfig", "nodeConfig", "isCompiled"], ["of(tableConfig, nodeConfig, isCompiled)"])
    factory = UmlClass("StreamOperatorFactory", [], ["createStreamOperator(parameters)", "getChainingStrategy()"], kind="interface")
    simple = UmlClass("SimpleOperatorFactory", ["operator"], [])
    codegen = UmlClass("CodeGenOperatorFactory", ["generatedClass"], [])
    t = UmlClass("Transformation (abstract)", ["name", "parallelism", "outputType"], ["getInputs()  abstract", "setParallelism(p)"], kind="abstract")
    one = UmlClass("OneInputTransformation", ["operatorFactory", "input"], [])
    sink = UmlClass("SinkTransformation", ["sink", "chainingStrategy"], [])
    part = UmlClass("PartitionTransformation", ["partitioner", "exchangeMode"], [])
    width = grid(d, [
        [(base, 60), (single, 270), (calc, 400)],
        [(config, 60), (factory, 270), (simple, 420), (codegen, 570)],
        [(t, 60), (one, 270)],
        [(part, 270)],
        [(sink, 270)],
    ], left=44)
    d.edge(base, single, kind="dep", a="bottom", b="top", label="instanceof 检查", label_anchor="start", dx=6)
    d.edge(calc, single, kind="impl", a="top", b="bottom", ta=(single.x + single.w / 2 - calc.x) / calc.w)
    d.edge(base, config, kind="create", a="right", b="left", ta=0.3, tb=0.3)
    d.edge(base, t, kind="create", a="top", b="top", ta=0.7, tb=0.3, label="translateToPlanInternal() 创建", tlabel=0.5, dy=-5)
    tree(d, t, [one, part, sink], (t.bottom + one.y) / 2, ta=0.6, tc=[0.5, 0.5, 0.5])
    d.edge(simple, factory, kind="impl", a="top", b="bottom", ta=(factory.x + factory.w / 2 - simple.x) / simple.w)
    d.edge(codegen, factory, kind="impl", a="left", b="left", ta=0.5, tb=0.3)
    d.edge(calc, codegen, kind="create", a="bottom", b="top", ta=0.5, tb=0.5)
    d.edge(one, factory, kind="assoc", a="left", b="right", ta=0.5, tb=0.5, label="operatorFactory", dy=-5)
    return d.render(width, 720)


@builder.figure("seq-stage6")
def seq_stage6():
    s = Sequence("svg-seq-stage6", "阶段 6 时序：ExecNodeGraph → Transformations")
    s.p("planner", "StreamPlanner", "planner")
    s.p("sink", "StreamExecSink", "ExecNode")
    s.p("agg", "StreamExecGroupAggregate", "ExecNode")
    s.p("exchange", "StreamExecExchange", "ExecNode")
    s.p("calc", "StreamExecCalc", "ExecNode")
    s.p("gen", "CalcCodeGenerator", "codegen")
    s.p("tr", "Transformation", "api.dag")
    s.msg("planner", "sink", "`translateToPlan(planner)`")
    s.self_("sink", "`transformation == null`：只翻译一次，之后直接复用缓存")
    s.msg("sink", "agg", "`getInputEdges().get(0).translateToPlan(planner)`")
    s.msg("agg", "exchange", "`getInputEdges().get(0).translateToPlan(planner)`")
    s.msg("exchange", "calc", "`getInputEdges().get(0).translateToPlan(planner)`")
    s.self_("calc", "`ExecNodeConfig.of(tableConfig, persistedConfig, isCompiled)`")
    s.msg("calc", "gen", "`CalcCodeGenerator.generateCalcOperator(...)`")
    s.note("gen", ["生成的算子是一段 Java 源码（Janino 编译），", "由 CodeGenOperatorFactory 携带，在 TaskManager 上实例化。"])
    s.ret("gen", "calc", "`CodeGenOperatorFactory`")
    s.msg("calc", "tr", "`new OneInputTransformation(input, \"Calc[2]\", factory, outputType, parallelism)`")
    s.note(("calc", "tr"), ["每个节点翻译完自己的 Transformation 后都留在 `translateToPlan` 中检查：", "`this instanceof SingleTransformationTranslator` 且", "`inputsContainSingleton(transformation)` 时 `setParallelism(1)`"])
    s.ret("calc", "exchange", "`Transformation`（Calc）")
    s.msg("exchange", "tr", "`new PartitionTransformation(input, new KeyGroupStreamPartitioner(keySelector, 128))`")
    s.self_("exchange", "`createTransformationMeta(\"exchange\", config).fill(transformation)`：名称 Exchange[3]")
    s.ret("exchange", "agg", "`PartitionTransformation`（Exchange[3]）")
    s.msg("agg", "tr", "`new OneInputTransformation(exchange, \"GroupAggregate[4]\", factory, ...)`")
    s.ret("agg", "sink", "`Transformation`（GroupAggregate）")
    s.msg("sink", "tr", "`DataStreamSink.forSink(dataStream, sink, ...)`：`new SinkTransformation(input, sink, outputType, \"Sink\", parallelism, ...)`")
    s.note("tr", ["SinkTransformation 只保存 Sink，不带算子工厂；", "SinkWriterOperatorFactory 在第 7 阶段", "由 SinkTransformationTranslator 创建。"])
    s.ret("sink", "planner", "`SinkTransformation`")
    s.self_("planner", "返回 `transformations ++ planner.extraTransformations`")
    s.note(("calc", "gen"), ["翻译顺序从 sink 出发递归向下：", "输入的 Transformation 先生成，", "所以每个节点都能直接引用它的输入。"])
    return s.render()


# ----------------------------------------------------------------------------------------
# stage 7: Transformations -> StreamGraph
# ----------------------------------------------------------------------------------------

@builder.figure("class-stage7")
def class_stage7():
    d = ClassDiagram("svg-class-stage7", "阶段 7 类图：Transformation 变成 StreamGraph")
    env = UmlClass("StreamExecutionEnvironment", ["transformations", "configuration"], ["generateStreamGraph(transformations)", "executeAsync(streamGraph)"])
    gen = UmlClass("StreamGraphGenerator", ["alreadyTransformed", "translatorMap"], ["generate(): StreamGraph", "transform(t)", "translate(translator, t)"])
    tt = UmlClass("TransformationTranslator", [], ["translateForStreaming(t, context)", "translateForBatch(t, context)"], kind="interface")
    ctx = UmlClass("Context", [], ["getStreamGraph()", "getStreamNodeIds(t)"], kind="interface")
    graph = UmlClass("StreamGraph", ["streamNodes", "sinks", "sources"], ["addOperator(...)", "addNode(...)", "addEdge(...)"])
    node = UmlClass("StreamNode", ["operatorFactory", "parallelism", "inEdges", "outEdges"], ["getId()", "getOperatorName()"])
    impls = UmlClass("TransformationTranslator 的实现类", ["OneInputTransformationTranslator", "SourceTransformationTranslator", "SinkTransformationTranslator", "PartitionTransformationTranslator", "LegacySourceTransformationTranslator"], ["translateInternal(...)"])
    p = UmlClass("StreamPartitioner (abstract)", [], ["copy()", "isPointwise()", "getDownstreamSubtaskStateMapper()"], kind="abstract")
    edge = UmlClass("StreamEdge", ["sourceId", "targetId", "outputPartitioner"], ["getPartitioner()"])
    fwd = UmlClass("ForwardPartitioner", [], ["selectChannel(record)"])
    key = UmlClass("KeyGroupStreamPartitioner", [], ["selectChannel(record)"])
    reb = UmlClass("RebalancePartitioner", [], ["selectChannel(record)"])
    width = grid(d, [
        [(env, 60), (graph, 260), (p, 580)],
        [(gen, 60), (node, 260), (edge, 490)],
        [(tt, 60), (impls, 260)],
        [(ctx, 60)],
    ])
    d.edge(env, gen, kind="create", a="right", b="left", label="new StreamGraphGenerator(...)")
    d.edge(gen, tt, kind="assoc", a="right", b="left", ta=0.2, tb=0.2, label="translatorMap.get(t.getClass())")
    d.edge(tt, ctx, kind="assoc", a="right", b="left", ta=0.5, tb=0.5, label="ContextImpl")
    d.edge(impls, tt, kind="impl", a="top", b="bottom")
    d.edge(gen, graph, kind="dep", a="bottom", b="top", ta=0.2, tb=0.6, label="generate()", tlabel=0.5, dy=-5)
    d.edge(graph, node, kind="create", a="right", b="left", label="addNode", tlabel=0.5, dy=-5)
    d.edge(graph, edge, kind="create", a="right", b="left", ta=0.85, tb=0.5, label="addEdge", tlabel=0.6, dy=-5)
    d.edge(node, edge, kind="assoc", a="bottom", b="top", ta=0.8, tb=0.8, label="inEdges / outEdges")
    d.edge(edge, p, kind="assoc", a="left", b="right", ta=0.8, tb=0.5, label="partitioner")
    d.add(fwd, 20, 720)
    d.add(key, fwd.right + 20, 720)
    d.add(reb, key.right + 20, 720)
    tree(d, p, [fwd, key, reb], 688)
    return d.render(width, 820)


@builder.figure("seq-stage7")
def seq_stage7():
    s = Sequence("svg-seq-stage7", "阶段 7 时序：Transformations → StreamGraph")
    s.p("exec", "DefaultExecutor", "planner")
    s.p("env", "StreamExecutionEnvironment", "streaming-api")
    s.p("gen", "StreamGraphGenerator", "streaming-api")
    s.p("tt", "TransformationTranslator", "streaming-api（实现在 runtime.translators）")
    s.p("graph", "StreamGraph", "streaming-api")
    s.p("node", "StreamNode", "streaming-api")
    s.msg("exec", "env", "`generateStreamGraph(transformations)`")
    s.msg("env", "gen", "`new StreamGraphGenerator(copy(transformations), config, checkpointCfg, ...)`")
    s.msg("env", "gen", "`generate()`")
    s.begin("loop", "从每个 sink Transformation 开始")
    s.msg("gen", "gen", "`transform(transformation)`")
    s.note("gen", ["alreadyTransformed 记录已经处理过的 Transformation；", "再次遇到时直接返回它对应的节点编号。"])
    s.msg("gen", "gen", "`translatorMap.get(transform.getClass())`")
    s.msg("gen", "gen", "`transform(input)`：先递归处理输入")
    s.msg("gen", "tt", "`translateForStreaming(transform, context)`")
    s.msg("tt", "graph", "`addOperator(...)` / `addSource(...)` / `addSink(...)`")
    s.msg("graph", "node", "`new StreamNode(id, slotSharingGroup, coLocationGroup, operatorFactory, operatorName, jobVertexClass)`")
    s.ret("node", "graph", "`StreamNode`")
    s.ret("graph", "tt", "节点编号")
    s.msg("tt", "graph", "`addEdge(inputId, outputId, typeNumber)`")
    s.ret("tt", "gen", "`Collection<Integer>`：生成的节点编号")
    s.end()
    s.ret("gen", "env", "`StreamGraph`")
    s.note(("exec", "gen"), ["这一阶段只构建图，不运行作业。", "PartitionTransformation 不产生算子，", "只在它与下游之间的边上设置分区器。"])
    return s.render()


# ----------------------------------------------------------------------------------------
# stage 8: StreamGraph -> JobGraph
# ----------------------------------------------------------------------------------------

@builder.figure("class-stage8")
def class_stage8():
    d = ClassDiagram("svg-class-stage8", "阶段 8 类图：StreamGraph 变成 JobGraph")
    utils = UmlClass("PipelineExecutorUtils", [], ["getJobGraph(pipeline, configuration, classLoader)"], kind="object")
    transif = UmlClass("FlinkPipelineTranslator", [], ["translateToJobGraph(...)", "translateToJSONExecutionPlan(...)"], kind="interface")
    trans = UmlClass("StreamGraphTranslator", [], ["translateToJobGraph(...)"])
    job = UmlClass("JobGraph", ["taskVertices", "snapshotSettings"], ["addVertex(vertex)", "getCheckpointingSettings()"])
    gen = UmlClass("StreamingJobGraphGenerator", ["streamGraph", "jobGraph", "chainedConfigs"], ["createJobGraph(classLoader, streamGraph, jobID)", "setChaining(...)", "createChain(...)", "createJobVertex(...)", "setPhysicalEdges()", "isChainable(edge, streamGraph)", "configureCheckpointing()"])
    hasher = UmlClass("StreamGraphHasherV2", [], ["traverseStreamGraphAndGenerateHashes(streamGraph)"])
    vertex = UmlClass("JobVertex", ["name", "parallelism", "inputs", "results"], ["setParallelism(p)", "connectNewDataSetAsInput(...)", "getProducedDataSets()"])
    jedge = UmlClass("JobEdge", ["source", "target", "distributionPattern"], ["getSourceId()", "getDistributionPattern()"])
    dataset = UmlClass("IntermediateDataSet", ["id", "producer", "resultType"], ["getId()", "getProducer()"])
    sc = UmlClass("StreamConfig", ["config"], ["setChainStart()", "setChainIndex(i)", "setTransitiveChainedTaskConfigs(configs)", "isChainStart() / isChainEnd()"])
    ck = UmlClass("JobCheckpointingSettings", ["checkpointCoordinatorConfiguration"], [])
    width = grid(d, [
        [(utils, 60), (hasher, 240)],
        [(transif, 60), (gen, 240), (jedge, 560)],
        [(trans, 60), (dataset, 560)],
        [(job, 60), (vertex, 240), (sc, 560)],
    ])
    d.edge(utils, transif, kind="dep", a="right", b="left", ta=0.3, tb=0.3, label="getJobGraph(...)")
    d.edge(trans, transif, kind="impl", a="left", b="right")
    d.edge(trans, gen, kind="create", a="bottom", b="top", label="streamGraph.getJobGraph(classLoader, jobID)")
    d.edge(gen, hasher, kind="dep", a="left", b="right", label="生成算子哈希")
    d.edge(gen, job, kind="create", a="top", b="bottom", ta=0.9, tb=0.3, label="addVertex(...)", tlabel=0.5, dy=-5)
    d.edge(gen, vertex, kind="create", a="right", b="left", ta=0.4, tb=0.3, label="new JobVertex(...)", tlabel=0.5, dy=-5)
    d.edge(gen, jedge, kind="dep", a="bottom", b="top", ta=0.2, tb=0.15, label="connect(...)", tlabel=0.5, dy=-5)
    d.edge(gen, dataset, kind="dep", a="bottom", b="top", ta=0.8, tb=0.2, label="connectNewDataSetAsInput(...)", tlabel=0.5, dy=-5)
    d.edge(vertex, jedge, kind="assoc", a="bottom", b="top", ta=0.2, tb=0.85, label="inputs", tlabel=0.3, dy=-5)
    d.edge(jedge, dataset, kind="assoc", a="right", b="left", label="source")
    d.edge(vertex, sc, kind="assoc", a="bottom", b="top", label="即链头的 StreamConfig")
    d.add(ck, gen.x, max(jedge.bottom, sc.bottom) + 60)
    d.edge(gen, ck, kind="create", a="left", b="left", ta=0.8, tb=0.5, label="configureCheckpointing()", tlabel=0.5, dx=-4, dy=-5)
    return d.render(width, ck.bottom + 40)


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


@builder.figure("seq-stage8")
def seq_stage8():
    s = Sequence("svg-seq-stage8", "阶段 8 时序：StreamGraph → JobGraph")
    s.p("env", "TableEnvironmentImpl", "table-api-java")
    s.p("exec", "Executor", "DefaultExecutor")
    s.p("utils", "PipelineExecutorUtils", "flink-clients")
    s.p("tr", "StreamGraphTranslator", "flink-clients")
    s.p("gen", "StreamingJobGraphGenerator", "streaming-api")
    s.p("job", "JobGraph", "flink-runtime")
    s.msg("env", "exec", "`createPipeline(transformations, tableConfig, jobName)`")
    s.msg("exec", "exec", "`executionEnvironment.generateStreamGraph(transformations)`（第 7 阶段）")
    s.ret("exec", "env", "`StreamGraph`（它实现了 Pipeline 接口）")
    s.msg("env", "exec", "`executeAsync(pipeline)`")
    s.msg("exec", "exec", "`executionEnvironment.executeAsync(streamGraph)`")
    s.msg("exec", "exec", "→ `PipelineExecutor.execute(streamGraph, configuration, classLoader)`")
    s.msg("exec", "utils", "`getJobGraph(pipeline, configuration, classLoader)`（由 PipelineExecutor 的实现调用）")
    s.self_("utils", "`FlinkPipelineTranslationUtil.getJobGraph(classLoader, pipeline, configuration, parallelism)` 选择 translator")
    s.msg("utils", "tr", "`translateToJobGraph(pipeline, configuration, parallelism)`")
    s.msg("tr", "gen", "`streamGraph.getJobGraph(classLoader, jobID)`")
    s.self_("gen", "preValidate → 生成算子哈希 → setChaining(createChain)")
    s.begin("loop", "每条算子链（createChain 回到链头时调用 createJobVertex）")
    s.msg("gen", "job", "`jobGraph.addVertex(new JobVertex(...))`")
    s.end()
    s.self_("gen", "设置输出 → setPhysicalEdges → setSlotSharingAndCoLocation → setManagedMemoryFraction → configureCheckpointing")
    s.msg("gen", "job", "`setSnapshotSettings(...)`, `setExecutionConfig(...)`, `setJobConfiguration(...)`")
    s.self_("gen", "并行序列化各顶点的 StreamConfig，等待全部完成")
    s.ret("gen", "tr", "`JobGraph`")
    s.ret("tr", "utils", "`JobGraph`")
    s.ret("utils", "exec", "`JobGraph`")
    s.note(("utils", "job"), ["执行器随后把 JobGraph 提交给集群，", "JobMaster 把它展开成 ExecutionGraph。", "这已超出本页的范围。"])
    return s.render()


if __name__ == "__main__":
    sys.exit(0 if builder.build(sys.argv[1:]) else 1)
