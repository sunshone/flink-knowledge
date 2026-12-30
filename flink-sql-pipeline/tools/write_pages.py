#!/usr/bin/env python3
"""Writes the stage pages from the bodies defined below, so that every page carries the same
header and navigation. The page bodies are the source of truth and live in this file; edit them
here and run `python3 tools/write_pages.py`, then `python3 tools/build.py`."""
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NAV = [("index.html", "总览"), ("1-sql-to-ast.html", "1 SQL → AST"), ("2-ast-to-operation.html", "2 AST → Operation"),
       ("3-operation-to-relnode.html", "3 Operation → RelNodes"), ("4-optimize.html", "4 RelNodes → OptimizedRelNodes"),
       ("5-execnodegraph.html", "5 OptimizedRelNodes → ExecNodeGraph"), ("6-transformations.html", "6 ExecNodeGraph → Transformations"),
       ("7-streamgraph.html", "7 Transformations → StreamGraph"), ("8-jobgraph.html", "8 StreamGraph → JobGraph")]


def page(active, title, body):
    nav = "\n".join('    <a href="%s"%s>%s</a>' % (href, ' class="active"' if href == active else "", label)
                    for href, label in NAV)
    return """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>%s · Flink SQL 编译与执行流程分析</title>
<link rel="stylesheet" href="assets/style.css">
</head>
<body>
<header class="top">
  <a class="brand" href="index.html">Flink SQL 编译与执行流程分析</a>
  <nav>
%s
  </nav>
  <nav class="alt">
    <a class="nav-home" href="../index.html">← 知识库首页</a>
  </nav>
</header>
<main class="wrap">
%s
</main>
<script src="assets/app.js"></script>
<script src="assets/stages.js"></script>
</body>
</html>
""" % (title, nav, body.strip("\n"))


def src(path_lines):
    kind, _, rest = path_lines.partition(":")
    return "<!--SNIPPET:src:%s-->\n<!--/SNIPPET:src:%s-->" % (path_lines, path_lines)


def probe(case, section):
    return "<!--SNIPPET:probe:%s:%s-->\n<!--/SNIPPET:probe:%s:%s-->" % (case, section, case, section)


def figure(name, caption, number):
    return """<figure class="diagram" id="fig-%s">
<div class="frame">
<!--DIAGRAM:%s-->
<!--/DIAGRAM:%s-->
</div>
<figcaption><b>图 %s</b> %s</figcaption>
</figure>""" % (name, name, name, number, caption)


def anchors(rows):
    cells = "".join("<tr><td>%s</td><td>%s</td></tr>" % (what, src(path)) for what, path in rows)
    return ("<h2 id=\"anchors\">源码锚点</h2>\n<table class=\"grid\">\n  <thead><tr><th>内容</th><th>位置</th></tr></thead>\n  <tbody>\n    %s\n  </tbody>\n</table>"
            % cells.replace("</tr><tr>", "</tr>\n    <tr>"))


PAGES = {}

# ----------------------------------------------------------------------------------------
PAGES["2-ast-to-operation.html"] = ("2 AST → Operation", "阶段 2：AST → Operation", """
<h1>阶段 2：AST → Operation</h1>
<p class="lead">Operation 是 Flink 对一条语句的结构化表示：DDL 语句对应各种 <code>ExecutableOperation</code>（如 CreateTableOperation），查询对应 QueryOperation，写入对应 ModifyOperation。把 SqlNode 变成 Operation 之前，规划器先对它做校验；对查询语句，这一阶段还会用 Calcite 生成关系代数（RelNode）。</p>

<h2 id="what">这一阶段做了什么</h2>
<ol>
  <li><b>校验。</b><code>FlinkPlannerImpl.validate</code> 使用 Calcite 的 SqlValidator 检查表是否存在、列的类型是否匹配、函数的签名是否正确，并为每个节点补上类型信息。查询中引用的表不存在、列不存在这类错误都在这里报出；写入的目标表是否存在不在这里检查，而是在同一阶段随后的 <code>convertSqlInsert</code> 中由 <code>catalogManager.getTableOrError</code> 检查。</li>
  <li><b>分派。</b><code>SqlNodeToOperationConversion.convertValidatedSqlNode</code> 先把节点交给已注册的转换器（<code>SqlNodeConverters</code>），由它们先按 SqlNode 的类、再按语句类型（SqlKind）认领；没有转换器认领时，再由 SqlNodeToOperationConversion 自己的方法处理其余 DDL 与 INSERT。</li>
  <li><b>查询语句。</b><code>SqlQueryConverter</code> 调用 SqlToRelConverter，把 SELECT 翻译成 RelNode 树，包装成 <code>PlannerQueryOperation</code>。RelNode 保存在它的 <code>calciteTree</code> 中。</li>
  <li><b>写入语句。</b><code>convertSqlInsert</code> 根据目标表得到 <code>SinkModifyOperation</code>，它记录目标表和作为子节点的 QueryOperation。</li>
</ol>
<div class="key">
  <p>RelNode 在这一阶段就已经生成。后面的第 3 阶段不会重新翻译 SQL，只是把 PlannerQueryOperation 中的 RelNode 取出来，接上 sink 节点。</p>
</div>

<h2 id="class">类图</h2>
%s
<table class="grid">
  <thead><tr><th>类或关系</th><th>说明</th></tr></thead>
  <tbody>
    <tr><td><code>Operation</code> 的三个分支</td><td><code>QueryOperation</code> 表示查询，<code>ModifyOperation</code> 表示写入、更新或删除，<code>ExecutableOperation</code> 表示可以自己执行的 DDL 与命令；<code>SET</code>、<code>HELP</code> 等少数命令直接实现 Operation。</td></tr>
    <tr><td><code>PlannerQueryOperation</code></td><td>查询的载体。除了 RelNode，它还提供解析后的 schema。</td></tr>
    <tr><td><code>SinkModifyOperation</code></td><td>写入语句的载体。child 指向被写入的查询，另带有动态选项与静态分区信息。</td></tr>
    <tr><td><code>SqlNodeConverter</code> 的实现类</td><td>每类语句一个转换器，例如 SqlQueryConverter 只认领 SqlKind.QUERY。</td></tr>
    <tr><td><code>FlinkPlannerImpl</code></td><td>封装 Calcite 的校验器与转换器，提供 <code>validate</code> 与 <code>rel</code> 两个方法。</td></tr>
  </tbody>
</table>

<h2 id="sequence">时序图</h2>
%s

<h2 id="evidence">示例作业在这一阶段的产物</h2>
<p>示例作业被转换成一个 <code>SinkModifyOperation</code>。它的子节点是 <code>PlannerQueryOperation</code>，其中的 RelNode 已经是一棵完整的关系代数树：LogicalAggregate、LogicalProject、LogicalFilter、LogicalTableScan。</p>
%s

<h3>校验错误在这一阶段被发现</h3>
<p>列不存在：</p>
%s
<p>写入的目标表不存在（由 <code>convertSqlInsert</code> 调用 <code>catalogManager.getTableOrError</code> 检查）：</p>
%s
<p>另外两条与解析相关的行为。一次传入两条语句时，ParserImpl 在第 1 阶段之后拒绝执行：</p>
%s
<p><code>executeSql</code> 也接受 EXPLAIN 语句：<code>convertRichExplain</code> 生成 <code>ExplainOperation</code>，<code>executeInternal</code> 遇到它时调用 <code>explainInternal</code>，把解释结果作为 TableResult 的内容返回；<code>explainSql</code> 则直接返回解释字符串：</p>
%s

<h2 id="explain">EXPLAIN 输出的是什么</h2>
<p>很多人以为 EXPLAIN 中“Abstract Syntax Tree”一节打印的是 SqlNode。对照上面的 SqlNode 树可以看出，它打印的其实是第 3 阶段的逻辑计划：以 LogicalSink 为根的 RelNode 树。原因是规划器的 explain 方法在这一节直接打印了逻辑计划。</p>
%s

%s
""" % (figure("class-stage2", "阶段 2 涉及的类。灰色虚线框是 Calcite 的类。", "2-1"),
       figure("seq-stage2", "以 INSERT ... SELECT ... 为例，SqlNode 被校验并转换成 Operation。", "2-2"),
       probe("caseA", "stage2"), probe("caseE", "error"), probe("caseF", "error"), probe("caseG", "error"),
       probe("caseC", "explain_executeSql"), probe("caseC", "explainSql"),
       anchors([
           ("SqlNodeToOperationConversion.convert", "flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/operations/SqlNodeToOperationConversion.java:256-275"),
           ("SqlQueryConverter.convertSqlNode", "flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/operations/converters/SqlQueryConverter.java:45-52"),
           ("FlinkPlannerImpl.validate", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/calcite/FlinkPlannerImpl.scala:115-121"),
           ("FlinkPlannerImpl.rel", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/calcite/FlinkPlannerImpl.scala:204-240"),
           ("explain 打印逻辑计划", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/delegation/StreamPlanner.scala:103-112"),
       ])))

# ----------------------------------------------------------------------------------------
PAGES["3-operation-to-relnode.html"] = ("3 Operation → RelNodes", "阶段 3：Operation → RelNodes", """
<h1>阶段 3：Operation → RelNodes</h1>
<p class="lead">从这一阶段开始进入规划器的翻译流程。<code>PlannerBase.translate</code> 把每个 ModifyOperation 翻译成一棵以 sink 节点为根的逻辑计划，然后依次进入优化、生成 ExecNode 图和生成 Transformation 三个阶段。</p>

<h2 id="what">这一阶段做了什么</h2>
<ol>
  <li><b>取出查询的计划。</b><code>translateToRel</code> 调用 RelBuilder 的 <code>queryOperation(child).build()</code>，得到第 2 阶段保存在 PlannerQueryOperation 中的 RelNode。</li>
  <li><b>找到 sink。</b>对写入操作，规划器从 SinkModifyOperation 携带的 ContextResolvedTable 取出目标表（第 2 阶段已由 CatalogManager 解析），再用 <code>FactoryUtil.createDynamicTableSink</code> 创建对应的 <code>DynamicTableSink</code>（旧式连接器经 <code>TableFactoryUtil.findAndCreateTableSink</code>）。</li>
  <li><b>接上 sink 节点。</b><code>DynamicSinkUtils.convertSinkToRel</code> 先准备 sink（校验分区、INSERT OVERWRITE 与元数据写入能力），再校验查询结果与 sink 的列类型，必要时插入隐式类型转换，最后创建 <code>LogicalSink</code> 节点作为整棵树的根。</li>
</ol>
<p>流模式与批模式共用 PlannerBase 中的这段逻辑，区别在于各自的子类 StreamPlanner 与 BatchPlanner 提供了不同的优化器和翻译方法。</p>

<h2 id="class">类图</h2>
%s
<table class="grid">
  <thead><tr><th>类或关系</th><th>说明</th></tr></thead>
  <tbody>
    <tr><td><code>PlannerBase</code></td><td>规划器的基类。translate 是整条翻译流程的入口，依次调用 translateToRel、optimize、translateToExecNodeGraph、translateToPlan。</td></tr>
    <tr><td><code>StreamPlanner</code> 与 <code>BatchPlanner</code></td><td>流模式与批模式的规划器，决定了使用哪套优化规则和哪套物理节点。</td></tr>
    <tr><td><code>FlinkRelBuilder</code></td><td>Flink 的计划构建器，继承 Calcite 的 RelBuilder；queryOperation 是它自己的方法，这里只用来取出已存在的 RelNode。</td></tr>
    <tr><td><code>DynamicSinkUtils</code></td><td>把 sink 接到查询计划上，负责分区、OVERWRITE、元数据的校验与列类型校验。与 sink 协商变更流模式不在这里，而在第 4 阶段的 <code>FlinkChangelogModeInferenceProgram</code>。</td></tr>
  </tbody>
</table>

<h2 id="sequence">时序图</h2>
%s

<h2 id="evidence">示例作业在这一阶段的产物</h2>
<p>与第 2 阶段的 RelNode 相比，这里只多了一个根节点 <code>LogicalSink</code>，其余部分原样保留。</p>
%s

%s
""" % (figure("class-stage3", "阶段 3 涉及的类。", "3-1"),
       figure("seq-stage3", "SinkModifyOperation 被翻译成以 LogicalSink 为根的逻辑计划。", "3-2"),
       probe("caseA", "stage3"),
       anchors([
           ("PlannerBase.translate", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/delegation/PlannerBase.scala:170-183"),
           ("PlannerBase.translateToRel", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/delegation/PlannerBase.scala:187-310"),
           ("DynamicSinkUtils.convertSinkToRel", "flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/connectors/DynamicSinkUtils.java:193-299"),
       ])))

# ----------------------------------------------------------------------------------------
PAGES["4-optimize.html"] = ("4 RelNodes → OptimizedRelNodes", "阶段 4：RelNodes → OptimizedRelNodes", """
<h1>阶段 4：RelNodes → OptimizedRelNodes</h1>
<p class="lead">优化器把以 LogicalSink 为根的逻辑计划改写成物理计划。流模式使用 <code>StreamCommonSubGraphBasedOptimizer</code>：它先把计划按 sink 切成若干块，再对每个块执行一条优化程序链：默认由十一个程序组组成，开启 <code>table.optimizer.join-reorder-enabled</code> 后为十二个。</p>

<h2 id="what">这一阶段做了什么</h2>
<ol>
  <li><b>切块。</b><code>RelNodeBlockPlanBuilder</code> 为每个 sink 建立一个块，并找出块之间的公共子计划。多个 sink 共用的子计划只优化一次。</li>
  <li><b>构造优化链。</b><code>FlinkStreamProgram.buildProgram</code> 按配置构造一条 <code>FlinkChainedProgram</code>。程序分三类：Hep 程序按规则集合反复匹配；Volcano 程序枚举等价计划并按代价选择；其余是直接改写计划的自定义程序，例如去相关、时间指示器转换和 changelog 推断。</li>
  <li><b>逻辑优化与改写。</b>先展开子查询、去相关、下推谓词、整理投影，再用一次 Volcano 搜索把 Calcite 的 Logical 节点换成 FlinkLogical 节点，然后执行流模式特有的逻辑改写，例如识别 Top-N。</li>
  <li><b>物理转换。</b>再一次 Volcano 搜索把计划换成 StreamPhysical 节点，要求根节点的特征为 STREAM_PHYSICAL。</li>
  <li><b>物理改写。</b>移动 watermark 节点、推断每个节点的 changelog 特征、处理 mini-batch，并执行其余物理改写规则。</li>
</ol>

<h2 id="programs">优化程序链</h2>
%s

<h2 id="class">类图</h2>
%s
<table class="grid">
  <thead><tr><th>类或关系</th><th>说明</th></tr></thead>
  <tbody>
    <tr><td><code>Optimizer</code> 与两个实现</td><td>流模式与批模式各有一个基于公共子图的优化器，都继承自抽象类 <code>CommonSubGraphBasedOptimizer</code>，后者实现 <code>Optimizer</code> 接口。</td></tr>
    <tr><td><code>RelNodeBlock</code></td><td>计划中的一个块，保存原始计划与优化后的计划，并记录它依赖的子块。</td></tr>
    <tr><td><code>FlinkStreamProgram</code></td><td>把各个程序按固定顺序组装成 FlinkChainedProgram。</td></tr>
    <tr><td><code>FlinkHepRuleSetProgram</code> 与 <code>FlinkVolcanoProgram</code></td><td>两种执行 Calcite 规则的程序。前者传入规则集合，后者还要求输出计划带有指定特征。</td></tr>
    <tr><td><code>FlinkStreamRuleSets</code></td><td>各个阶段使用的规则集合，例如 LOGICAL_OPT_RULES 与 PHYSICAL_OPT_RULES。</td></tr>
  </tbody>
</table>

<h2 id="sequence">时序图</h2>
%s

<h2 id="evidence">示例作业在这一阶段的产物</h2>
<p>优化后的计划全部由 StreamPhysical 节点组成。与优化前相比有两处变化：过滤与投影被合并成一个 Calc 节点；聚合之前多了一个按 category 哈希分区的 Exchange，因为分组聚合要求同一个键的记录到达同一个并行实例。</p>
%s

%s
""" % (figure("flow-optimize-programs", "流模式的优化程序链。黄色节点使用 Volcano 代价搜索，其余使用 Hep 规则匹配或自定义程序直接改写计划。", "4-1"),
       figure("class-stage4", "阶段 4 涉及的类。", "4-2"),
       figure("seq-stage4", "优化器对每个计划块执行优化程序链。", "4-3"),
       probe("caseA", "stage4"),
       anchors([
           ("PlannerBase.optimize", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/delegation/PlannerBase.scala:319-330"),
           ("StreamCommonSubGraphBasedOptimizer", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/plan/optimize/StreamCommonSubGraphBasedOptimizer.scala:47-128"),
           ("FlinkStreamProgram.buildProgram", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/plan/optimize/program/FlinkStreamProgram.scala:44-320"),
       ])))

# ----------------------------------------------------------------------------------------
PAGES["5-execnodegraph.html"] = ("5 OptimizedRelNodes → ExecNodeGraph", "阶段 5：OptimizedRelNodes → ExecNodeGraph", """
<h1>阶段 5：OptimizedRelNodes → ExecNodeGraph</h1>
<p class="lead">ExecNodeGraph 是优化后的物理计划的另一种表示。每个物理节点对应一个 ExecNode，ExecNode 只保存描述算子所需的参数，并且可以被序列化成 JSON。有了它，计划可以缓存起来反复执行，也便于在计划上做二次处理。</p>

<h2 id="what">这一阶段做了什么</h2>
<ol>
  <li><b>检查。</b><code>PlannerBase.translateToExecNodeGraph</code> 先确认每个根节点（每个 sink 对应的 RelNode）都是 FlinkPhysicalRel，否则抛出异常。</li>
  <li><b>递归转换。</b><code>ExecNodeGraphGenerator.generate</code> 从根节点出发做后序遍历：先转换所有输入，再转换当前节点。当前节点调用物理节点的 <code>translateToExecNode()</code>，得到一个 ExecNode。</li>
  <li><b>连接输入。</b>为每个输入创建一条 ExecEdge，只记录来源节点与目标节点（目前只支持 FORWARD 类型的 shuffle）。目标节点对输入的要求（例如是否要求特定分布）保存在目标 ExecNode 自己的 inputProperties 中。生成器用一张表记录已经转换过的物理节点，同一个物理节点只转换一次。</li>
  <li><b>二次处理。</b>流模式没有注册任何处理器；批模式注册了多个处理器，在生成的图上做进一步调整。</li>
</ol>

<h2 id="class">类图</h2>
%s
<table class="grid">
  <thead><tr><th>类或关系</th><th>说明</th></tr></thead>
  <tbody>
    <tr><td><code>FlinkPhysicalRel</code></td><td>流模式与批模式的物理节点共同的接口，约定每个物理节点都能翻译成 ExecNode。</td></tr>
    <tr><td><code>ExecNodeGraphGenerator</code></td><td>完成转换与连接，并用 visitedRels 表避免重复转换。</td></tr>
    <tr><td><code>ExecNode</code> 与 <code>ExecNodeBase</code></td><td>ExecNode 是接口，ExecNodeBase 是公共基类，保存节点的配置与输入边。</td></tr>
    <tr><td><code>StreamExecCalc</code>、<code>StreamExecSink</code></td><td>具体的 ExecNode。每个 ExecNode 都带有 ExecNodeMetadata 注解，其中的名称与版本用于 JSON 序列化。</td></tr>
    <tr><td><code>ExecEdge</code> 与 <code>ExecNodeGraph</code></td><td>ExecEdge 表示节点之间的边，ExecNodeGraph 保存根节点列表。</td></tr>
  </tbody>
</table>

<h2 id="sequence">时序图</h2>
%s

<h2 id="evidence">示例作业在这一阶段的产物</h2>
<p>ExecNode 图与优化后的物理计划一一对应：五个物理节点对应五个 ExecNode，描述信息也基本相同。EXPLAIN 输出的“Optimized Execution Plan”就是由这些 ExecNode 的描述信息打印出来的。</p>
%s

%s
""" % (figure("class-stage5", "阶段 5 涉及的类。", "5-1"),
       figure("seq-stage5", "物理计划被递归转换成 ExecNode 图。", "5-2"),
       probe("caseA", "stage5"),
       anchors([
           ("PlannerBase.translateToExecNodeGraph", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/delegation/PlannerBase.scala:337-357"),
           ("ExecNodeGraphGenerator.generate", "flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/plan/nodes/exec/ExecNodeGraphGenerator.java:51-83"),
           ("FlinkPhysicalRel.translateToExecNode", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/plan/nodes/physical/FlinkPhysicalRel.scala:52-65"),
           ("StreamPhysicalCalc.translateToExecNode", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/plan/nodes/physical/stream/StreamPhysicalCalc.scala:46-61"),
       ])))

# ----------------------------------------------------------------------------------------
PAGES["6-transformations.html"] = ("6 ExecNodeGraph → Transformations", "阶段 6：ExecNodeGraph → Transformations", """
<h1>阶段 6：ExecNodeGraph → Transformations</h1>
<p class="lead">Transformation 是 DataStream API 中对“一次数据转换”的描述，也是后续生成 StreamGraph 的输入。这一阶段把每个 ExecNode 翻译成一个 Transformation，并在翻译过程中生成算子工厂，例如通过代码生成得到 Calc 算子。</p>

<h2 id="what">这一阶段做了什么</h2>
<ol>
  <li><b>入口。</b><code>StreamPlanner.translateToPlan</code> 对 ExecNode 图中的每个根节点调用 <code>translateToPlan(planner)</code>。</li>
  <li><b>模板方法。</b><code>ExecNodeBase.translateToPlan</code> 是 final 方法：如果当前节点还没有生成 Transformation，就先为它组装 ExecNodeConfig，再调用子类实现的 <code>translateToPlanInternal</code>。生成的 Transformation 缓存在节点里，同一个节点只翻译一次。</li>
  <li><b>翻译顺序。</b>每个节点先取得输入节点的 Transformation，所以翻译从 sink 出发递归向下进行，最先生成的是 source。</li>
  <li><b>生成算子。</b>以 Calc 为例，<code>CommonExecCalc.translateToPlanInternal</code> 调用 CalcCodeGenerator 生成一段 Java 源码，包装成 <code>CodeGenOperatorFactory</code>，再创建 OneInputTransformation。数据交换节点只创建一个 PartitionTransformation，不带算子。</li>
  <li><b>并行度。</b>对于只生成一个 Transformation 的节点，如果它的输入要求 SINGLETON 分布，并行度会被强制设为 1。其余节点在这一阶段按输入的并行度设置，或者保持 -1；保持 -1 的在生成 StreamGraph 时改用环境配置的并行度。</li>
</ol>

<h2 id="class">类图</h2>
%s
<table class="grid">
  <thead><tr><th>类或关系</th><th>说明</th></tr></thead>
  <tbody>
    <tr><td><code>ExecNodeBase.translateToPlan</code></td><td>final 模板方法，负责缓存与配置；具体翻译逻辑由各个 ExecNode 实现。</td></tr>
    <tr><td><code>SingleTransformationTranslator</code></td><td>约定该节点翻译成恰好一个 Transformation。</td></tr>
    <tr><td><code>Transformation</code> 的子类</td><td>OneInputTransformation 对应一输入算子，PartitionTransformation 对应数据交换，SinkTransformation 对应新式的 sink。</td></tr>
    <tr><td><code>StreamOperatorFactory</code> 的实现</td><td>CodeGenOperatorFactory 携带生成的代码，SimpleOperatorFactory 直接携带算子实例；SinkWriterOperatorFactory 只携带 Sink，它要到第 7 阶段生成 StreamGraph 时才由 SinkTransformationTranslator 创建。</td></tr>
  </tbody>
</table>

<h2 id="sequence">时序图</h2>
%s

<h2 id="evidence">示例作业在这一阶段的产物</h2>
<p>示例作业生成六个 Transformation。编号是探针为了便于阅读加上的，名称中方括号里的数字是对应 ExecNode 的编号（由 ExecNodeContext.newNodeId 分配），例如 Calc[2] 表示编号为 2 的 StreamExecCalc；Transformation 自身的编号是另一套，在生成 StreamGraph 时用作节点编号。并行度为 -1 表示沿用环境配置；Calc 及其上游的并行度为 1，因为它们是从并行度为 1 的数据源派生出来的。</p>
%s

<h3>不经过聚合的作业</h3>
<p>去掉聚合后，计划中没有数据交换，Transformation 树中也就没有 PartitionTransformation：</p>
%s

%s
""" % (figure("class-stage6", "阶段 6 涉及的类。", "6-1"),
       figure("seq-stage6", "从 sink 出发递归生成 Transformation。", "6-2"),
       probe("caseA", "stage6"), probe("caseB", "stage6"),
       anchors([
           ("StreamPlanner.translateToPlan", "flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/delegation/StreamPlanner.scala:81-93"),
           ("ExecNodeBase.translateToPlan", "flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/plan/nodes/exec/ExecNodeBase.java:165-185"),
           ("CommonExecCalc.translateToPlanInternal", "flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/plan/nodes/exec/common/CommonExecCalc.java:90-115"),
       ])))

# ----------------------------------------------------------------------------------------
PAGES["7-streamgraph.html"] = ("7 Transformations → StreamGraph", "阶段 7：Transformations → StreamGraph", """
<h1>阶段 7：Transformations → StreamGraph</h1>
<p class="lead">从这里开始离开 Table 层。StreamGraph 是 DataStream API 的逻辑执行图：节点是算子，边带有分区方式。Table 层在构造 Pipeline 时调用 <code>StreamExecutionEnvironment.generateStreamGraph</code>，把 Transformation 树转换成 StreamGraph。</p>

<h2 id="what">这一阶段做了什么</h2>
<ol>
  <li><b>入口。</b><code>DefaultExecutor.createPipeline</code> 先把 Table 的配置应用到 StreamExecutionEnvironment，再调用 <code>generateStreamGraph(transformations)</code>。</li>
  <li><b>创建生成器。</b>StreamExecutionEnvironment 为每次生成创建一个 StreamGraphGenerator，并传入 Transformation 列表的副本。</li>
  <li><b>递归转换。</b><code>StreamGraphGenerator.generate</code> 对每个 Transformation 调用 <code>transform</code>：先按 Transformation 的类型找到对应的 <code>TransformationTranslator</code>，再在 <code>translate</code> 中递归处理它的输入，最后调用 translator。</li>
  <li><b>翻译。</b>translator 调用 StreamGraph 的 <code>addOperator</code>、<code>addSource</code>、<code>addSink</code> 创建 StreamNode，再用 <code>addEdge</code> 创建带有分区器的 StreamEdge。PartitionTransformation 不创建 StreamNode：它的 translator 用 <code>addVirtualPartitionNode</code> 登记一个虚拟分区节点，记下分区器与交换模式；下游用 <code>addEdge</code> 连接这个虚拟编号时，StreamGraph 把它解析回真实的上游节点，并把分区器放到新建的 StreamEdge 上。</li>
  <li><b>去重。</b>生成器记录已经处理过的 Transformation，同一个 Transformation 再次出现时直接返回它对应的节点编号。</li>
</ol>

<h2 id="class">类图</h2>
%s
<table class="grid">
  <thead><tr><th>类或关系</th><th>说明</th></tr></thead>
  <tbody>
    <tr><td><code>StreamGraphGenerator</code></td><td>遍历 Transformation，并为每个 Transformation 找到对应的 translator。</td></tr>
    <tr><td><code>TransformationTranslator</code> 及其实现类</td><td>每种 Transformation 一个 translator， translatorMap 按 Transformation 的类型索引。</td></tr>
    <tr><td><code>StreamGraph</code>、<code>StreamNode</code>、<code>StreamEdge</code></td><td>图、节点与边。节点保存算子工厂与并行度，边保存分区器。</td></tr>
    <tr><td><code>StreamPartitioner</code> 的实现</td><td>ForwardPartitioner 把记录原样传给下游，KeyGroupStreamPartitioner 按键分组，RebalancePartitioner 轮询分配。</td></tr>
  </tbody>
</table>

<h2 id="sequence">时序图</h2>
%s

<h2 id="evidence">示例作业在这一阶段的产物</h2>
<p>示例作业的 StreamGraph 有五个节点。聚合节点与 Calc 节点之间的边使用 KeyGroupStreamPartitioner，其余的边使用 ForwardPartitioner。各节点的算子工厂类型不同：Calc 使用代码生成的 CodeGenOperatorFactory，sink writer 使用持有 Sink、运行时才创建 SinkWriterOperator 的 SinkWriterOperatorFactory，其余节点使用直接携带算子实例的 SimpleOperatorFactory（或其子类）。</p>
%s

<h3>不经过聚合的作业</h3>
<p>去掉聚合后，所有的边都是 ForwardPartitioner：</p>
%s

%s
""" % (figure("class-stage7", "阶段 7 涉及的类。", "7-1"),
       figure("seq-stage7", "StreamGraphGenerator 递归地把 Transformation 转换成 StreamNode 与 StreamEdge。", "7-2"),
       probe("caseA", "stage7"), probe("caseB", "stage7"),
       anchors([
           ("DefaultExecutor.createPipeline", "flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/delegation/DefaultExecutor.java:73-100"),
           ("StreamExecutionEnvironment.generateStreamGraph 与 getStreamGraphGenerator", "flink-streaming-java/src/main/java/org/apache/flink/streaming/api/environment/StreamExecutionEnvironment.java:2517-2543"),
           ("StreamGraphGenerator.generate", "flink-streaming-java/src/main/java/org/apache/flink/streaming/api/graph/StreamGraphGenerator.java:274-305"),
           ("StreamGraphGenerator.transform", "flink-streaming-java/src/main/java/org/apache/flink/streaming/api/graph/StreamGraphGenerator.java:481-545"),
           ("StreamGraphGenerator.translate", "flink-streaming-java/src/main/java/org/apache/flink/streaming/api/graph/StreamGraphGenerator.java:786-815"),
           ("注册的 translator", "flink-streaming-java/src/main/java/org/apache/flink/streaming/api/graph/StreamGraphGenerator.java:176-194"),
       ])))

# ----------------------------------------------------------------------------------------
PAGES["8-jobgraph.html"] = ("8 StreamGraph → JobGraph", "阶段 8：StreamGraph → JobGraph", """
<h1>阶段 8：StreamGraph → JobGraph</h1>
<p class="lead">JobGraph 是提交给集群的作业图。它把可以在一起执行的算子合并成一个 JobVertex，并记录顶点之间的数据依赖、槽共享组与 checkpoint 设置。<code>StreamingJobGraphGenerator</code> 完成从 StreamGraph 到 JobGraph 的转换。</p>

<h2 id="what">这一阶段做了什么</h2>
<p><code>TableEnvironmentImpl</code> 在执行 INSERT 时先调用 <code>createPipeline</code> 得到 StreamGraph，再调用 <code>executeAsync(pipeline)</code>。执行器通过 <code>PipelineExecutorUtils.getJobGraph</code> 与 <code>StreamGraphTranslator</code> 调用 <code>streamGraph.getJobGraph()</code>，进入 <code>StreamingJobGraphGenerator</code>。生成的步骤如下：</p>
%s
<p>能否链化由 <code>isChainable</code> 判断，需要同时满足以下条件：</p>
<ul>
  <li>下游节点只有这一条输入边；</li>
  <li>作业允许链化，且上下游在同一个槽共享组；</li>
  <li>上下游算子的链化策略允许（上游不能是 NEVER，下游不能是 NEVER 或 HEAD）；</li>
  <li>边的分区器是 Forward，且交换模式不是 BATCH，而不是按 key 分组、重平衡或 Rescale；</li>
  <li>属于 YieldingOperatorFactory 的下游算子（例如 sink writer）不能接到以 legacy source 为链头的链上。</li>
</ul>

<h2 id="class">类图</h2>
%s
<table class="grid">
  <thead><tr><th>类或关系</th><th>说明</th></tr></thead>
  <tbody>
    <tr><td><code>PipelineExecutorUtils</code> 与 <code>StreamGraphTranslator</code></td><td>客户端一侧的入口。StreamGraph 实现了 Pipeline 接口，由 StreamGraphTranslator 翻译成 JobGraph。</td></tr>
    <tr><td><code>StreamingJobGraphGenerator</code></td><td>链化、连接顶点、设置槽共享与 checkpoint 配置。</td></tr>
    <tr><td><code>StreamGraphHasherV2</code></td><td>为每个算子生成确定性的哈希，哈希决定算子在状态恢复时对应的位置。</td></tr>
    <tr><td><code>JobGraph</code>、<code>JobVertex</code>、<code>JobEdge</code>、<code>IntermediateDataSet</code></td><td>作业图的组成：顶点、顶点的输入边与中间数据集。</td></tr>
    <tr><td><code>StreamConfig</code></td><td>每个 JobVertex 的配置。链头的配置中保存链内其余算子的配置，TaskManager 运行时据此重建整条算子链。</td></tr>
  </tbody>
</table>

<h2 id="sequence">时序图</h2>
%s

<h2 id="evidence">示例作业在这一阶段的产物</h2>
<p>示例作业得到两个 JobVertex。第一个顶点包含数据源与 Calc，并行度为 1；第二个顶点包含聚合与 sink writer，并行度为 2。两个顶点之间是 ALL_TO_ALL 的数据依赖，因为它们之间的边按 key 分组。两个顶点属于同一个槽共享组，checkpoint 间隔为 30 秒。</p>
%s

<h3>不经过聚合的作业</h3>
<p>去掉聚合后，sink writer 没有与上游合并，而是单独成为一个 JobVertex。此时上游的链以 legacy source（Collection Source）为链头，而 sink writer 的算子工厂属于 YieldingOperatorFactory，链化规则不允许把它接到这样的链上。</p>
%s

%s
""" % (figure("flow-jobgraph-steps", "生成 JobGraph 的七个步骤。", "8-1"),
       figure("class-stage8", "阶段 8 涉及的类。", "8-2"),
       figure("seq-stage8", "从构造 Pipeline 到生成 JobGraph。", "8-3"),
       probe("caseA", "stage8"), probe("caseB", "stage8"),
       anchors([
           ("TableEnvironmentImpl.executeInternal（Transformations）", "flink-table/flink-table-api-java/src/main/java/org/apache/flink/table/api/internal/TableEnvironmentImpl.java:1016-1032"),
           ("PipelineExecutorUtils.getJobGraph", "flink-clients/src/main/java/org/apache/flink/client/deployment/executors/PipelineExecutorUtils.java:50-73"),
           ("StreamGraphTranslator.translateToJobGraph", "flink-clients/src/main/java/org/apache/flink/client/StreamGraphTranslator.java:50-57"),
           ("StreamingJobGraphGenerator.createJobGraph", "flink-streaming-java/src/main/java/org/apache/flink/streaming/api/graph/StreamingJobGraphGenerator.java:237-330"),
           ("createChain", "flink-streaming-java/src/main/java/org/apache/flink/streaming/api/graph/StreamingJobGraphGenerator.java:663-777"),
           ("isChainable 与 areOperatorsChainable", "flink-streaming-java/src/main/java/org/apache/flink/streaming/api/graph/StreamingJobGraphGenerator.java:1516-1600"),
       ])))


def main():
    for name, (title, _, body) in PAGES.items():
        with open(os.path.join(ROOT, name), "w", encoding="utf-8") as f:
            f.write(page(name, title, body))
        print("wrote", name)


if __name__ == "__main__":
    main()
