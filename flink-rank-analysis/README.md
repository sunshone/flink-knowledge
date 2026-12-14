# Flink Rank 算子：原理与实现流程分析

对原生 Flink 1.19 的 Rank 算子（流模式 Top-N、批模式 RANK、窗口 Top-N）的源码分析，以静态网页的形式交付。

- 源码依据：`/root/gfv/repos/flink`，分支 `release-1.19`，commit `46cbe8bc9d9`。
- 实跑环境：原生 Flink 1.19.2，进程内 MiniCluster，并行度 1。页面中的计划与输出都来自实跑。

## 查看方式

用浏览器打开 `index.html`。页面不依赖网络，也不需要启动服务；直接以 `file://` 方式打开即可。

| 页面 | 内容 |
|---|---|
| `index.html` | 结论速览、案例一览、目录结构与复现方法 |
| `1-principle.html` | 语义、识别模式、增量维护原理，以及十四个 SQL 案例（八个可交互推演） |
| `2-planner.html` | 从 SQL 到 Transformation 的规划流程 |
| `3-runtime.html` | 运行期的算子栈、五个 Function 的状态模型与处理步骤 |
| `4-class-diagram.html` | 四张类图 |
| `5-sequence-diagram.html` | 五张时序图 |
| `6-batch-window.html` | 批模式的 RankOperator 与窗口 Top-N |

页面中的灰色代码小标签（例如 `StreamExecRank.java:237-343`）是指向本地 Flink 源码的链接，路径相对于本目录。

## 目录

```
index.html, 1-principle.html, ...     页面（正文手写，标记块由 tools/build.py 生成）
assets/style.css, assets/app.js       样式与交互式推演器
diagrams/*.svg                        十三张图，可单独打开
diagrams/*.puml                        四张类图和五张时序图的 PlantUML 源文件，可用 PlantUML 重新渲染
diagrams/preview/*.png                不用浏览器查看图时的 PNG 预览（类图和时序图由 PlantUML 渲染，带中文；其余四张不含中文字形）
sql/, data/                           案例的 SQL 与固定输入
verify/RankDemo.java                  在 Flink 上执行案例，输出 EXPLAIN 与变更流
verify/StateProbe.java                用 Flink 原版 Function 类记录每一步之后的内部状态
demo-out/                             实跑输出、推演数据
tools/simulate.py                     Flink Function 的 Python 移植（推演数据来源）
tools/check_state_probe.py            推演数据与原版 Function 类的逐项比较
tools/svgkit.py, tools/build.py       四张流程图的绘图工具与构建脚本；类图和时序图由构建脚本用 PlantUML 渲染
tools/legacy_svgkit_uml.py            改用 PlantUML 之前用绘图库画类图和时序图的旧定义，仅供回溯
tools/preview.py                      SVG 转 PNG 预览
tools/check_stepper.js                推演器脚本的无界面自检
```

## 复现

```bash
# 需要 JDK 17 与一套原生的 Flink 1.19 发行版
FLINK_HOME=/path/to/flink-1.19.2 bash verify/run.sh   # 实跑案例并完成三层核对
python3 tools/build.py                                # 重新生成图，并写回页面
python3 tools/preview.py                              # 刷新四张流程图的 PNG 预览
jjs tools/check_stepper.js -- "$PWD"                  # 自检推演器脚本
```

## 推演数据是如何核对的

页面里的交互式推演展示算子每处理一条记录之后的内部状态。这些状态由 `tools/simulate.py` 产生，它是 Flink 五个 Function 的逐行移植。为了确认它与原版实现一致，做了三层核对：

1. 与 Flink 单元测试对照：单元测试中的 14 个测试方法（共 23 组输入与期望输出）由移植代码重新运行，输出逐条相同。
2. 与真实作业对照：案例 A、A2、B、B2、C、D、E、F 在 Flink 1.19.2 上实际运行，推演得到的变更流与作业输出逐行相同。
3. 与原版类对照：`verify/StateProbe.java` 把同样的输入交给 `flink-table-runtime` 中的原版 Function 类，用内存对象模拟状态，记录每一步之后的缓冲与状态；46 个步骤的输入、输出、缓冲、状态与推演数据全部一致。
