# velox 状态后端框架分析

分析 GFV 项目中 velox 状态后端框架的实现，以静态网页交付。框架位于 velox 的 `experimental/stateful/` 目录：`state/` 是状态存储层，其余是有状态算子框架、定时器与水位线、检查点的读写；velox4j 和 gluten-flink 负责把它接入 Flink。每一页先用 UML 图（类图、时序图、活动图、组件图）说明结构或调用顺序，再用表格逐项解释，并给出源码位置。

入口：用浏览器打开 `index.html`。页面不依赖网络，不需要启动服务。

## 内容来源

- velox：`/root/gfv/repos/velox`，分支 `gluten-20260829`，`velox/experimental/stateful/` 目录。
- velox4j：`/root/gfv/repos/velox4j/src/main/`。
- gluten-flink 运行时：`/root/gfv/repos/gluten/gluten-flink/runtime/src/main/java/org/apache/gluten/`。

页面中的位置缩写：`V/` 代表 `velox/experimental/stateful/`，`J/` 代表 velox4j 的 `src/main/`，`G/` 代表 gluten-flink 运行时的 `org/apache/gluten/` 目录。

## 目录

| 路径 | 内容 |
|---|---|
| `index.html` | 总览：框架由哪几部分组成、关键结论、按问题阅读、检查与边界 |
| `1-architecture.html` 到 `7-built-on.html` | 七个主题页：状态存储层的结构、状态类型与读写路径、键与命名空间、有状态算子框架、定时器与水位线、检查点与恢复、基于框架的算子 |
| `assets/` | 页面样式与脚本 |
| `diagrams/*.svg` | 生成的图，可单独打开 |
| `diagrams/*.puml` | 16 张图的 PlantUML 源文件 |
| `diagrams/preview/*.png` | 图的 PNG 预览 |
| `tools/build.py` | 生成图，并把图写回页面 |

## 构建与检查

需要 Python 3、Java 和 PlantUML（`bash <技能目录>/scripts/plantuml_setup.sh` 可安装）。类图和组件图使用 PlantUML 内置的布局引擎，不需要 Graphviz。

```bash
python3 tools/build.py                                        # 生成图，写回页面，并给宽图加上占满窗口宽度的样式
python3 "$SKILL_SCRIPTS/puml.py" diagrams/<图名>.puml --png -o diagrams/preview   # 单张图的 PNG 预览
python3 "$SKILL_SCRIPTS/check_html.py" .                      # 页面结构、链接与锚点检查
```

`SKILL_SCRIPTS` 指 `flink-operator-html-analysis` 技能的 `scripts/` 目录。

## 页面里的标记

页面正文是写好的静态内容。`<!--DIAGRAM:名称--> … <!--/DIAGRAM:名称-->` 之间的图由 `tools/build.py` 覆盖，不要手工修改。
