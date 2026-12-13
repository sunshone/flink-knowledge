# 原生 Flink SQL 优化过程分析：逻辑优化阶段与物理优化阶段

对原生 Flink 1.19 流模式下 SQL 计划的优化过程做源码分析，以静态网页交付：优化器怎样切分计划，程序链由哪些程序组成、按什么顺序运行，每个程序组对计划做了什么，以及 Exchange、ChangelogNormalize 这些节点在哪一步出现。

- 源码依据：Flink `release-1.19`（commit `46cbe8bc9d9`），位于 `/root/gfv/repos/flink`。
- 运行环境：原生 Flink 1.19.2 发行版（`/opt/flink-1.19.2`）。探针 `verify/OptimizeProbe.java` 只调用规划器完成规划，不向任何集群提交作业。

入口：用浏览器打开 `index.html`。页面不依赖网络，不需要启动服务。

## 页面

| 页面 | 内容 |
|---|---|
| `index.html` | 项目说明、应当记住的结论（含四条对常见说法的更正）、案例清单、复现方法 |
| `1-logical-optimize.html` | 逻辑优化阶段：入口与总流程、块计划、程序链（流程图 图 1-1）、逻辑阶段的 9 个程序组，以及 `case_filter_agg`、`case_project`、`case_filter_join`、`case_subquery`、`case_rank`、`case_join_reorder_off`、`case_join_reorder_on`、`case_blocks` 的证据 |
| `2-physical-optimize.html` | 物理优化阶段：PHYSICAL Volcano 程序、Exchange 与 ChangelogNormalize 的来源、物理改写组、交给 ExecNode 图、批模式的差异（只读源码），以及 `case_rank`、`case_minibatch`、`case_watermark_transpose` 的证据 |
| `3-class-diagrams.html` | 4 张类图：优化器层次与块计划、程序链与三类优化程序、约定与逻辑规则、物理规则与 Exchange 的来源 |
| `4-sequence-diagrams.html` | 7 张时序图：逻辑阶段、PHYSICAL 程序、物理改写组、一个 Hep 程序、一个 Volcano 程序、join-reorder 开关、两个 sink 时的块计划 |

页面中的灰色代码小标签是指向本地 Flink 源码的链接，路径相对于本目录。

## 构建与检查

```bash
SKILL_SCRIPTS=/root/gfv/.opencode/skills/flink-operator-html-analysis/scripts

FLINK_HOME=/opt/flink-1.19.2 bash verify/run.sh     # 编译并运行探针，输出写入 demo-out/demo-output.txt
python3 tools/build.py                              # 渲染 12 张图（1 张流程图、11 张 PlantUML 图），并把探针输出写回页面
python3 "$SKILL_SCRIPTS/puml.py" diagrams/class-optimizer.puml --png -o diagrams/preview   # 某张 UML 图的 PNG 预览
python3 "$SKILL_SCRIPTS/preview.py" --root .        # 流程图的 PNG 预览（不含中文字形）
python3 "$SKILL_SCRIPTS/check_html.py" .            # 页面结构、链接与锚点检查，应输出 problems: 0
```

类图与时序图由 PlantUML 从 `diagrams/*.puml` 生成，改图先改 `.puml` 再运行 `python3 tools/build.py`。机器上没有 PlantUML 或中文字体时，先运行技能目录下的 `bash scripts/plantuml_setup.sh`。探针直接调用规划器的内部方法，因此运行时用 `opt/flink-table-planner_2.12-*.jar` 代替了 `lib/flink-table-planner-loader-*.jar`，并排除 `lib/` 下的 gluten jar。

## 目录

| 路径 | 内容 |
|---|---|
| `index.html`、`1-*.html` … `4-*.html` | 页面 |
| `assets/style.css`、`assets/app.js` | 页面样式（左侧导航）与导航高亮 |
| `diagrams/*.puml` | 11 张 UML 图（4 张类图、7 张时序图）的 PlantUML 源文件 |
| `diagrams/*.svg` | 生成的图，可单独打开；`diagrams/preview/*.png` 是 PNG 预览 |
| `research/optimize-notes.md` | 调研笔记：事实与源码锚点（`path:line-range`） |
| `verify/OptimizeProbe.java`、`verify/run.sh` | 探针与运行脚本 |
| `demo-out/demo-output.txt` | 探针输出：每个案例的 SQL、优化前的计划、逐程序回放的中间计划、规则归因与最终计划 |
| `tools/build.py` | 图的注册、流程图的绘制、把探针输出转成页面的片段 |

## 页面里的标记

页面正文手写；标记之间的内容由 `tools/build.py` 覆盖，不要手改。

| 标记 | 内容 |
|---|---|
| `<!--DIAGRAM:名称--> … <!--/DIAGRAM:名称-->` | 图的 SVG，同时写入 `diagrams/名称.svg`：流程图来自 `builder.figure`，UML 图由 `builder.uml("名称", "diagrams/名称.puml")` 经 PlantUML 渲染 |
| `<!--SNIPPET:p:案例:小节--> … <!--/SNIPPET:p:案例:小节-->` | 探针输出中一个案例的一个小节，原样打印 |
| `<!--SNIPPET:steps:案例-->` | 该案例逐程序回放的步骤表（`groups` 小节） |
| `<!--SNIPPET:pg:案例:步骤-->` | 回放中某一步之后打印的计划；步骤写作“程序组序号.子程序路径”，如 `4.1.2.1` 对应 `[4] predicate_pushdown.1.2@1` |
| `<!--SNIPPET:rules:案例:序号-->` | 规则归因小节的第 n 个条目（从 0 数起） |
| `<!--SNIPPET:bl:案例:小节-->` | `case_blocks` 的小节中关于块的那几行 |
| `<!--SNIPPET:rc:案例-->` | 回放的最终计划与 `PlannerBase.optimize(root)` 是否一致 |
| `<!--SNIPPET:cases-->` | 总览页的案例清单 |
| `<!--SNIPPET:a:别名-->` | 指向本地源码的链接，别名定义在 `tools/build.py` 的 `ANCHORS` |

## 与技能流程的差别

技能 `flink-operator-html-analysis` 的第 4 步（把运行时的类逐行移植为 Python，对每条记录之后的内部状态做三层核对）不适用于本题目：逻辑优化与物理优化是规划阶段的工作，没有逐条记录的运行时状态可以推演。本项目没有 `simulate.py`、`walkthrough.json` 与交互式推演器，`assets/app.js` 只负责导航高亮。运行证据是探针在优化过程中打印的中间计划，以及每个案例的 `replay_check`（回放的最终计划与 `PlannerBase.optimize(root)` 一致）。

## 核对源码后对调研笔记的补充

页面以 `research/optimize-notes.md` 为主要依据。写入页面前核对了其中关键的源码行，有三处比笔记更具体：

- 物理算子规则不都是 `ConverterRule`：连接规则 `StreamPhysicalJoinRule` 继承 `StreamPhysicalJoinRuleBase`，后者直接继承 Calcite 的 `RelOptRule`（`StreamPhysicalJoinRuleBase.scala:38-44`）。
- 创建 Exchange 的代码是 `FlinkExpandConversionRule` 伴生对象的 `satisfyDistribution`；除该规则的 `onMatch` 外，`TwoStageOptimizedAggregateRule.scala:127` 与 `TwoStageOptimizedWindowAggregateRule.java:132` 也直接调用它。`case_minibatch` 里局部聚合与全局聚合之间的 Exchange 因此出现在物理改写组的第 5 个子程序。
- 源扫描规则插入 `ChangelogNormalize` 的条件是“upsert 源，或者 `table.exec.source.cdc-events-duplicate` 开启的 CDC 源”，并且要求定义了主键（`StreamPhysicalTableSourceScanRule.scala:67-70`、`DynamicSourceUtils.java:261-288`）。

## 没有验证的部分

- Calcite 的内部实现（`HepPlanner`、`VolcanoPlanner`、`Programs`、`AbstractConverter` 的登记）：仓库里没有 Calcite 的源码，页面中相应位置已标明。
- 批模式：没有运行，批模式的差异只来自阅读源码。
- 多个 sink 时优化器内部的三遍优化过程：探针只直接调用了块计划的构造器并比较了最终结果。
- 探针中没有触发的程序与规则（如 `temporal_join_rewrite`、`decorrelate`、`time_indicator`、水位线下推到表扫描的规则）：它们的作用来自阅读源码。
- 页面没有在浏览器中实际渲染：构建机器上没有浏览器，请打开页面确认中文排版。
