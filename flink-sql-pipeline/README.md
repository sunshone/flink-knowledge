# Flink SQL 编译与执行流程分析

对原生 Flink 中一条 SQL 语句从字符串到 JobGraph 的八个阶段做源码分析，以静态网页交付。每个阶段都有类图、时序图和同一条 SQL 在该阶段的真实产物。

- 源码依据：Flink `release-1.19`（commit `46cbe8bc9d9`），位于 `/root/gfv/repos/flink`。
- 实跑环境：原生 Flink 1.19.2，进程内 MiniCluster，并行度 2，不向运行中的集群提交作业。

## 查看方式

用浏览器打开 `index.html`。页面不依赖网络，不需要启动服务。

| 页面 | 内容 |
|---|---|
| `index.html` | 八个阶段总览、结论速览、示例作业在各阶段的产物、错误的发现阶段 |
| `1-sql-to-ast.html` | SQL → AST（SqlNode） |
| `2-ast-to-operation.html` | AST → Operation（校验，查询语句在此生成 RelNode） |
| `3-operation-to-relnode.html` | Operation → RelNodes（LogicalSink） |
| `4-optimize.html` | RelNodes → OptimizedRelNodes（优化程序链） |
| `5-execnodegraph.html` | OptimizedRelNodes → ExecNodeGraph |
| `6-transformations.html` | ExecNodeGraph → Transformations |
| `7-streamgraph.html` | Transformations → StreamGraph |
| `8-jobgraph.html` | StreamGraph → JobGraph（链化与 StreamConfig） |

页面中的灰色代码小标签是指向本地 Flink 源码的链接，路径相对于本目录。

## 目录

```
index.html, 1-*.html ...     页面
assets/style.css, app.js     页面样式与导航高亮
assets/stages.js             总览页的“阶段”切换组件
diagrams/*.svg               十九张图（总览、八张类图、八张时序图、两张流程图，其中一张是优化程序链）
diagrams/*-stage?.drawio     八张类图和八张时序图的源文件，可用 draw.io 打开和编辑；对应的 .svg 由它导出
diagrams/preview/*.png       不用浏览器查看图时的 PNG 预览（类图和时序图由 draw.io 导出，带中文；三张流程图的预览不含中文字形）
verify/PipelineProbe.java    逐阶段打印产物并运行示例作业
verify/run.sh                编译并运行探针
demo-out/demo-output.txt     探针的原始输出
sql/sample.sql               示例作业
tools/build.py               流程图的定义与页面装配；类图和时序图读取 draw.io 的导出结果
tools/export_drawio.sh       把 diagrams/*.drawio 导出为 .svg 和 PNG 预览（需要 draw.io 桌面命令行）
tools/legacy_svgkit_uml.py   改用 draw.io 之前用绘图库画类图和时序图的旧定义，仅供回溯，构建不再使用
tools/write_pages.py         第 2 到第 8 阶段页面的正文
```

## 复现

```bash
FLINK_HOME=/path/to/flink-1.19.2 bash verify/run.sh   # 逐阶段打印产物并运行示例作业
python3 tools/write_pages.py                          # 由正文生成第 2 到第 8 阶段的页面
bash tools/export_drawio.sh                           # 修改过 .drawio 文件后重新导出类图和时序图
python3 tools/build.py                                # 重新生成流程图，并把所有图写回页面
```

探针直接调用规划器的内部方法，因此运行时用 `opt/flink-table-planner_2.12-*.jar` 代替了 `lib/flink-table-planner-loader-*.jar`。

## 产物的取得方式

`PipelineProbe.java` 对示例作业依次打印语法分析得到的 SqlNode、解析得到的 Operation，再调用 `PlannerBase.translateToRel`、`optimize`、`translateToExecNodeGraph`、`translateToPlan`、`generateStreamGraph` 与 `getJobGraph` 打印各阶段的产物。这些正是 `TableEnvironmentImpl` 内部使用的同一组方法。作业随后被真正执行一次，页面中的变更流输出取自这次运行。
