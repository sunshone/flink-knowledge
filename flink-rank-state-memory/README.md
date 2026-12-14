# GFV Rank / Top-N 算子族的状态后端内存模型

对 GFV 栈上三个流式排名算子的状态后端做源码分析，以静态网页交付：Top-1（`FastTop1Ranker`）、Top-N（`AppendOnlyTopNRanker`）与 FirstN（`AppendOnlyFirstNRanker`）在一个运行中的算子里持有哪些内存结构，谁拥有它们，它们如何互相指向，内存记在哪个池的账上，以及内存何时分配、何时释放。最后与原生 Flink 1.19 的三个对应函数对照。

- 源码依据：velox 分支 `rank-firstn`（`ffe5879ed`）、velox4j 分支 `rank-firstn`（`7d6ebc6`）、gluten（检出为 `main` 分支；本站引用的运行期文件在 `main` 与 `rank-firstn` 上内容相同，`StreamExecRank.java` 的行号按 `main` 给出），位于 `/root/gfv/repos/`；原生 Flink `release-1.19`（`46cbe8bc9d9`），位于 `/root/gfv/repos/flink`。
- 所有结论来自阅读源码。本站没有运行作业，也没有测量内存；页面中的灰色代码小标签是指向本地源码的链接，路径相对于本目录。

入口：用浏览器打开 `index.html`。页面不依赖网络，不需要启动服务。

## 页面

| 页面 | 内容 |
|---|---|
| `index.html` | 项目说明、应当记住的五条结论（只有缓存有上限且单位是 key 的个数；行存储、key 表与状态表随 key 数增长且不能溢写；两个内存池而大多数状态不在其中；`eraseRows` 不归还内存池；没有任何东西被 checkpoint）、三个算子的对照、复现方法 |
| `1-shared-layout.html` | 共享布局：图的记法、Java 侧与 JNI 边界（图 1-1）、C++ 侧的两个内存域（图 1-2）、所有权三张类图（图 1-3 至 1-5）、key 行的生命周期状态图（图 1-6）、结构清单 |
| `2-top1.html` | Top-1：一个分区键的两条指针链（图 2-1）、多个分区键（图 2-2）、缓存未命中（图 2-3）、行被替换（图 2-4）、尺寸 |
| `3-topn.html` | Top-N：状态列表与树缓冲（图 3-1）、离开名次窗口的行（图 3-2）、缓存容量公式与算例、每个 key 的常驻分配 |
| `4-firstn.html` | FirstN：每个 key 一个计数器（图 4-1）、瞬态行的分配与擦除（图 4-2） |
| `5-lifetime.html` | 生命周期：一个输入批的时间线（图 5-1）、批边界流程图（图 5-2）、缓存淘汰释放什么、`close()` 的销毁顺序（图 5-3）、没有 checkpoint 的后果、不能溢写的原因 |
| `6-native-compare.html` | 原生 Flink 1.19：HashMapStateBackend（图 6-1）与 RocksDB backend（图 6-2）下每个 key 的状态，以及与 GFV 的对照表 |

## 构建与检查

```bash
SKILL_SCRIPTS=/root/gfv/.opencode/skills/flink-operator-html-analysis/scripts

python3 tools/build.py                                                        # 渲染 19 张图（18 张 PlantUML 图、1 张 svgkit 流程图），并把图与源码链接写回页面
for f in diagrams/*.puml; do python3 "$SKILL_SCRIPTS/puml.py" "$f" --png -o diagrams/preview; done   # PlantUML 图的 PNG 预览
python3 "$SKILL_SCRIPTS/preview.py" --root . flow-batch-boundary              # 流程图的 PNG 预览（不含中文字形）
python3 "$SKILL_SCRIPTS/check_html.py" .                                      # 页面结构、链接与锚点检查，应输出 problems: 0
```

类图、时序图、状态图与内存区域图由 PlantUML 从 `diagrams/*.puml` 生成，改图先改 `.puml` 再运行 `python3 tools/build.py`。机器上没有 PlantUML 或中文字体时，先运行技能目录下的 `bash scripts/plantuml_setup.sh`。构建只读取 `/root/gfv/repos` 下的源码，不修改它们。

## 目录

| 路径 | 内容 |
|---|---|
| `index.html`、`1-*.html` … `6-*.html` | 页面 |
| `assets/style.css`、`assets/app.js` | 页面样式（左侧导航、记法表的颜色标记）与导航高亮 |
| `diagrams/*.puml` | 18 张 PlantUML 图的源文件：8 张内存区域图、3 张类图、1 张状态图、6 张时序图 |
| `diagrams/*.svg` | 生成的图，可单独打开；`diagrams/preview/*.png` 是 PNG 预览 |
| `research/memory-notes.md` | 调研笔记：事实与源码锚点（`path:line-range`） |
| `tools/build.py` | 图的注册、流程图的绘制、源码链接的别名表 `ANCHORS` |

## 页面里的标记

页面正文手写；标记之间的内容由 `tools/build.py` 覆盖，不要手改。

| 标记 | 内容 |
|---|---|
| `<!--DIAGRAM:名称--> … <!--/DIAGRAM:名称-->` | 图的 SVG，同时写入 `diagrams/名称.svg`：UML 图由 `builder.uml("名称", "diagrams/名称.puml")` 经 PlantUML 渲染，流程图来自 `builder.figure` |
| `<!--SNIPPET:s:别名--> … <!--/SNIPPET:s:别名-->` | 指向本地源码的链接，显示为“文件名:起止行”；别名到“仓库、路径、行范围”的映射在 `tools/build.py` 的 `ANCHORS` |

## 与技能流程的差别

技能 `flink-operator-html-analysis` 的第 4 步（把运行时的类逐行移植为 Python，对每条记录之后的内部状态做三层核对）不适用于本题目：本站描述的是数据结构与它们的生命周期，没有“每处理一条记录之后的内部状态”可以逐步核对。本项目没有 `simulate.py`、`walkthrough.json` 与交互式推演器，`assets/app.js` 只负责导航高亮。时序图里的每一步都对应源码中的一处调用，页面用源码链接给出。

## 核对源码后对调研笔记的更正

页面以 `research/memory-notes.md` 为主要依据。写入页面前打开了其中关键的源码行，有五处与笔记不同，页面与图均按源码书写：

- **`RowContainer::numRows()` 会收缩。**笔记 §3.3 说它“计的是累计分配数、从不收缩”。`eraseRows` 经 `freeRowsExtraMemory` 把 `numRows_` 减去擦除的行数（`RowContainer.cpp:483`），而 `numRows()` 返回 `numRows_`（`RowContainer.h:394-395`），所以它是仍在使用的行数；“从不收缩”的是 `numRows_` 与 `numFreeRows_` 之和。`HeapStateKeySpace.h:404-409` 的注释与代码不一致。
- **输出转换的行号归属。**笔记 §6 把 `Arrow.toArrowVector(allocator, loadedVector)` 与它的 `finally` 关闭记在 `VectorOutputBridge.java:78` 与 `:100-101`。两处都在 `FlinkRowToVLVectorConvertor.java` 的 `toRowData` 里（第 78 行与第 96-105 行）；`VectorOutputBridge.java:99-101` 是调用它的地方。
- **`StreamExecRank.java` 的行号。**笔记引用的 `:411` 是 `rank-firstn` 分支上的行；本地检出是 `main` 分支，同一个读取在第 211 行。页面的链接指向 `main` 的检出。
- **RocksDB 复合键的字节顺序。**笔记 §7.2 写作“key-group | namespace | key”。`SerializedCompositeKeyBuilder.java:184-214` 先写 key group，再写 key，最后写 namespace；map state 在其后追加 user key（`:145-154`）。
- **`HeapStateKeySpace` 成员的销毁顺序（注释与规则相反，笔记的结论不受影响）。**`HeapStateKeySpace.h:601-604` 的注释说 `hashTable_` 先于 lookup 销毁；按成员声明的逆序析构，声明在最后的 `probeKeyLookup_` 先析构，`hashTable_` 后析构。笔记 §4.4 的结论（lookup 先死）与声明顺序一致。

## 没有验证的部分

- 内存耗尽时的实际失败形态：velox 根池的容量没有上限，对无限容量的池调用 `grow` 会直接失败，但内存真正耗尽时先出现的是哪一种错误，没有追踪到底。
- 每个对象的确切字节数：页面只给出分配点、数量与增长单位，没有实测。
- probe 用的 `HashLookup`、解码输入用的 `DecodedVector` 的缓冲区计入哪个内存池，没有核对（页面中标为“未核实”）。
- 输入向量与输出向量的精确释放点：只核对了分配点与持有者（`RowVector` 的引用、输出记录），没有逐行追踪释放。
- Arrow 分配器的内存是否计入 Flink 的 managed memory：没有核对。
- `HashTable` 的桶数组在 key 数下降后是否收缩：没有核对（排名算子里 key 行只增不减，这一路径不会被触发）。
- 页面没有在浏览器中实际渲染：构建机器上没有浏览器，请打开页面确认中文排版。
