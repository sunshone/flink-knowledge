# velox 内核知识库总结

velox 列式引擎内核知识库（十章）的网页版总结：每一章一页，外加一个总览页。页面面向读者，先用图和表讲解原理，再给出文字详解。页面是静态的，直接用浏览器打开 `index.html` 即可，不需要联网，也不需要启动服务。

## 内容来源

- 章节文档：`/root/gfv/skills/velox-kernel-knowledge-base/references/ch01` 到 `ch10`。
- 总览页的表格：`/root/gfv/skills/velox-kernel-knowledge-base/SKILL.md`。
- 交互式类图：`/root/gfv/knowledgeBase/velox-kernel-ch01` 到 `ch10` 的页面。

源码基线是 `/root/gfv/repos/velox` 的分支 `gluten-20260829`。锚点格式是 `目录/文件.扩展名:行号`，路径相对 `repos/velox/velox/`。

## 目录

| 路径 | 内容 |
|---|---|
| `index.html` | 总览：十章总表、查询路径时序图、跨章关键结论、按场景阅读、待核实清单 |
| `01-*.html` 到 `10-*.html` | 十章的总结页 |
| `learn/` | 培训层：入口 `learn/index.html`、一条 SQL 的旅程、十章一页版卡片（`card-01`–`card-10`）、术语表、两个实验手册；手写页面，不被 `tools/build.py` 覆盖；`learn/stepper.js` 为卡片内交互式步进推演脚本；`learn/diagrams/` 为教学层新增示意图的独立 SVG 文件（可单独打开） |
| `assets/` | 页面样式与脚本 |
| `diagrams/*.svg` | 生成的图，可单独打开 |
| `class-diagrams/` | 十章的交互式类图页和入口页 `velox-kernel-class-diagrams.html`；各章页面链接到这里，类图页中指向章节文档的链接指向 GitHub 上的 skills 仓库 |
| `diagrams/*.puml` | PlantUML 源文件：每章一张类图（`chNN-class`）、两张行为图（`chNN-flow-1`、`chNN-flow-2`，时序图、活动图或状态图），总览页的时序图 `gfv-query-path`、组件图 `gfv-stack` 和章节导图 `chapter-map` |
| `diagrams/flow-evidence.md` | 每张流程图的各步骤对应的原文依据 |
| `tools/flows.json` | 各章流程图的步骤数据 |
| `tools/build.py` | 生成图，并把生成块写回页面 |
| `tools/gen_class_puml.py` | 从知识库类图脚本 `tools/diagrams/chNN.py` 生成 `diagrams/chNN-class.puml`：覆盖全部类与关系，每个类保留一行成员摘要，完整成员见交互式类图 |

## 构建与检查

需要 Python 3；UML 图需要 Java 和 PlantUML（`bash <技能目录>/scripts/plantuml_setup.sh` 可安装）。类图和组件图使用 PlantUML 内置的布局引擎（源文件里的 `!pragma layout smetana`），不需要安装 Graphviz。

```bash
python3 tools/gen_class_puml.py                               # 知识库类图模型更新后，重新生成 diagrams/chNN-class.puml
python3 tools/build.py                                        # 生成图，把生成块写回页面，并给宽图加上占满窗口宽度的样式
python3 "$SKILL_SCRIPTS/preview.py" --root .                  # 流程图的 PNG 预览（不含中文字形）
python3 "$SKILL_SCRIPTS/puml.py" diagrams/gfv-query-path.puml --png -o diagrams/preview   # 时序图的 PNG 预览
python3 "$SKILL_SCRIPTS/check_html.py" .                      # 页面结构、链接与锚点检查（总览与十章）
python3 "$SKILL_SCRIPTS/check_html.py" learn                  # 教学层页面检查（脚本不递归子目录）
```

`SKILL_SCRIPTS` 指 `flink-operator-html-analysis` 技能的 `scripts/` 目录。`learn/` 下的页面是手写静态页，引用 `../diagrams/` 里已有的 SVG；流程图与类图仍由 `tools/build.py` 从 `.puml` 生成。新增页面里的源码锚点需按知识库锚点约定核对（`路径:行号`，跨仓带 `gluten:` / `velox4j:` 前缀）。

`diagrams/chNN-class.puml` 由 `tools/gen_class_puml.py` 从知识库的类图模型生成（节点与关系对齐 `class-diagrams/` 的交互式类图，并保留旧版静态图中的 `FunctionEntry`、`LocalPlanner`、`OperatorCtx`、`BlockingState` 等类）；不要手工改这些 `.puml`，改知识库类图模型后重跑生成器与 `tools/build.py`。

## 页面里的标记

页面正文是转写好的静态内容。下面两类标记之间的内容由 `tools/build.py` 覆盖，不要手工修改：

| 标记 | 内容 |
|---|---|
| `<!--DIAGRAM:名称--> … <!--/DIAGRAM:名称-->` | 内联的图，同时写入 `diagrams/名称.svg` |
| `<!--SNIPPET:kb:名称--> … <!--/SNIPPET:kb:名称-->` | 总览页里取自 `SKILL.md` 的表格和列表 |
