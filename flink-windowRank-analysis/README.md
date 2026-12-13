# Flink WindowRank 算子分析（窗口 Top-N）

源码依据：`/root/gfv/repos/flink`（Flink 1.19，`flink-table-planner` 与 `flink-table-runtime`）。
实跑环境：原生 Flink 1.19.2 发行版，进程内 MiniCluster，并行度 1，不向任何运行中的集群提交作业。

入口：用浏览器打开 `index.html`。

## 构建与检查

```bash
FLINK_HOME=/opt/flink bash verify/run.sh        # 实跑 16 个案例、记录原版类的内部状态、三层核对
python3 tools/build.py                          # 生成 11 张图，并把图与实跑结果写回页面
python3 "$SKILL_SCRIPTS/puml.py" diagrams/planner-classes.puml --png -o diagrams/preview   # 用 PlantUML 渲染某张 UML 图的 PNG 预览
python3 "$SKILL_SCRIPTS/preview.py" --root .    # SVG 转 PNG 预览（不含中文字形）
python3 "$SKILL_SCRIPTS/check_html.py" .        # 页面结构、链接与锚点检查
jjs "$SKILL_SCRIPTS/check_stepper.js" -- "$PWD" # 推演器脚本自检（JDK 8）
```

`SKILL_SCRIPTS` 指向技能 `flink-operator-html-analysis` 的 `scripts/` 目录。类图与时序图由 PlantUML 从 `diagrams/*.puml` 生成；机器上没有 PlantUML 时先运行技能目录下的 `bash scripts/plantuml_setup.sh`。

## 目录

| 路径 | 内容 |
|---|---|
| `index.html`、`1-*.html` … `4-*.html` | 页面：总览、原理与 SQL 案例、规划期、运行期、逐步推演 |
| `sql/` | 16 个案例的 SQL |
| `data/` | 固定输入 `bid.csv`，推演的步骤输入 `walkthrough-inputs.txt` |
| `verify/` | `WindowRankDemo.java`（实跑案例）、`WindowRankProbe.java`（驱动原版处理器并记录内部状态）、`run.sh` |
| `demo-out/` | 实跑输出 `demo-output.txt`、`*.explain.txt`，状态记录 `state-probe.json`，推演数据 `walkthrough.json`，核对记录 `walkthrough-check.txt` |
| `tools/` | `build.py`（流程图定义、UML 图注册与页面装配）、`simulate.py`（运行时类的 Python 移植与三层核对） |
| `diagrams/` | 生成的 SVG；`*.puml` 是 6 张 UML 图（类图、时序图）的 PlantUML 源文件，由 PlantUML 生成 SVG，改图先改 `.puml` 再重新构建；`diagrams/preview/` 是 PNG 预览 |
| `assets/` | 页面样式与推演器脚本 |

## 页面里的标记

页面正文手写；标记之间的内容由 `tools/build.py` 覆盖，不要手改：

| 标记 | 内容 |
|---|---|
| `<!--DIAGRAM:名称--> … <!--/DIAGRAM:名称-->` | 图的 SVG，同时写入 `diagrams/名称.svg`：流程图来自 `builder.figure("名称")`，UML 图由 `builder.uml("名称", "diagrams/名称.puml")` 经 PlantUML 渲染 |
| `<!--DATA:walkthrough--> … <!--/DATA:walkthrough-->` | 嵌入 `demo-out/walkthrough.json`，供推演器读取 |
| `<!--SNIPPET:sql:案例名--> … <!--/SNIPPET:sql:案例名-->` | 案例的 SQL |
| `<!--SNIPPET:plan:案例名-->`、`execplan`、`ast`、`changelogplan` | EXPLAIN 输出的各个部分 |
| `<!--SNIPPET:output:案例名--> … <!--/SNIPPET:output:案例名-->` | 实跑收集到的变更流 |
| `<!--SNIPPET:error:案例名--> … <!--/SNIPPET:error:案例名-->` | 报错案例的异常信息 |
| `<!--SNIPPET:execjson:案例名--> … <!--/SNIPPET:execjson:案例名-->` | 作业图中的算子与数据交换方式 |
| `<!--SNIPPET:case-table--> … <!--/SNIPPET:case-table-->` | 全部案例的结果一览 |
| `<!--SNIPPET:wsteps:推演名--> … <!--/SNIPPET:wsteps:推演名-->` | 一个推演案例的静态明细表 |
| `<!--SNIPPET:wcheck--> … <!--/SNIPPET:wcheck-->` | 三层核对的通过情况 |
| `<!--SNIPPET:a:别名--> … <!--/SNIPPET:a:别名-->` | 指向本地源码的链接，别名定义在 `tools/build.py` 的 `ANCHORS` |

交互式推演器：在页面里放 `<div class="stepper" data-case="推演名"></div>`。
