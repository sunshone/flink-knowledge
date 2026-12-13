#!/usr/bin/env python3
"""生成图，并把图与知识库表格写回页面。

    python3 tools/build.py            # 重新生成全部图，并重写所有页面里的标记块
    python3 tools/build.py NAME ...   # 只重画指定的图

图与生成块的来源：
- flow-chNN：第 N 章"关键流程"一节的流程图。步骤取自 tools/flows.json，
  每一步对应的原文依据见 diagrams/flow-evidence.md。
- gfv-query-path：GFV 栈中一次查询的路径，PlantUML 时序图，源文件 diagrams/gfv-query-path.puml。
- SNIPPET:kb:*：总览页的章节表、跨章结论、阅读路径和待核实清单，直接取自知识库的 SKILL.md。
"""
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SKILL_SCRIPTS = os.environ.get("SKILL_SCRIPTS", "/root/gfv/.opencode/skills/flink-operator-html-analysis/scripts")
KB_SKILL = os.environ.get("KB_SKILL", "/root/gfv/skills/velox-kernel-knowledge-base/SKILL.md")

sys.path.insert(0, SKILL_SCRIPTS)

from pagebuild import PageBuilder, esc  # noqa: E402
from svgkit import Flow  # noqa: E402,F401

builder = PageBuilder(root=ROOT, flink_repo=os.environ.get("VELOX_REPO", "/root/gfv/repos/velox/velox"))
# 本项目没有算子实跑，页面的生成块也不读取实跑输出，所以把读取实跑结果的入口换成空结果。
builder.demo = lambda: {"__order__": []}

FLOWS = json.load(open(os.path.join(ROOT, "tools", "flows.json"), encoding="utf-8"))

PAGE = {1: "01-common-base.html", 2: "02-type-system.html", 3: "03-vector-encoding.html",
        4: "04-plan-representation.html", 5: "05-expression-eval.html", 6: "06-functions-registry.html",
        7: "07-exec-engine.html", 8: "08-memory-spill.html", 9: "09-connectors-formats.html",
        10: "10-gfv-boundary.html"}


# ---- 流程图：每章一张，竖向排列该章关键流程的步骤 -------------------------------------------------

def flow_figure(name):
    spec = FLOWS[name]

    def draw():
        f = Flow("svg-" + name)
        last = len(spec["steps"]) - 1
        y = 46
        for i, step in enumerate(spec["steps"]):
            shape = "term" if i in (0, last) else "proc"
            f.node("s%d" % i, [step], 260, y, shape=shape)
            y += 86
        for i in range(last):
            f.edge("s%d" % i, "s%d" % (i + 1))
        return f.render()

    return draw


for _name in sorted(FLOWS):
    builder.figure(_name)(flow_figure(_name))

# UML 图（类图、时序图、活动图、状态图、组件图）和章节导图都用 PlantUML 画，源文件是 diagrams/*.puml
for _puml in sorted(os.listdir(os.path.join(ROOT, "diagrams"))):
    if _puml.endswith(".puml"):
        builder.uml(_puml[:-len(".puml")], "diagrams/" + _puml)


# ---- 总览页的表格：取自知识库 SKILL.md -----------------------------------------------------------

def inline(text):
    """Markdown 行内格式：反引号包住的部分显示为代码，其余原样转义。"""
    parts = re.split(r"`([^`]*)`", text)
    return "".join("<code>%s</code>" % esc(p) if i % 2 else esc(p) for i, p in enumerate(parts))


def kb_table(section):
    """SKILL.md 第 `section` 节里的第一张管道表：返回表头和数据行。"""
    lines = open(KB_SKILL, encoding="utf-8").read().splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("## %s." % section))
    rows = []
    for line in lines[start:]:
        if line.startswith("## ") and not line.startswith("## %s." % section):
            break
        if line.startswith("|"):
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if not all(set(c) <= set("-: ") for c in cells):
                rows.append(cells)
    return rows[0], rows[1:]


def kb_list(section):
    """SKILL.md 第 `section` 节里的编号列表。"""
    lines = open(KB_SKILL, encoding="utf-8").read().splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("## %s." % section))
    items = []
    for line in lines[start + 1:]:
        if line.startswith("## "):
            break
        if re.match(r"\d+\. ", line):
            items.append(re.sub(r"^\d+\. ", "", line))
    return items


def table(head, rows):
    th = "".join("<th>%s</th>" % inline(c) for c in head)
    tr = "".join("<tr>%s</tr>" % "".join("<td>%s</td>" % c for c in row) for row in rows)
    return ('<table class="grid"><thead><tr>%s</tr></thead><tbody>%s</tbody></table>' % (th, tr))


@builder.snippet("kb")
def kb_snippet(arg, demo):
    if arg == "chapters":
        head, rows = kb_table(2)
        body = []
        for row in rows:
            num = int(row[0])
            diagram = row[4].strip("`")
            body.append(['<a href="%s">%s</a>' % (PAGE[num], row[0]), inline(row[1]), inline(row[2]),
                         '<a href="class-diagrams/%s">%s</a>' % (diagram, diagram)])
        return table(["章", "标题", "覆盖目录", "交互式类图（class-diagrams 目录）"], body)
    if arg == "scenarios":
        head, rows = kb_table(3)
        return table(head, [[inline(c) for c in row] for row in rows])
    if arg == "pending":
        head, rows = kb_table(5)
        return table(["所属章", "问题"], [[inline(c) for c in row] for row in rows])
    if arg == "conclusions":
        return '<ol class="steps">%s</ol>' % "".join("<li>%s</li>" % inline(item) for item in kb_list(4))
    raise SystemExit("unknown kb snippet %s" % arg)


# ---- 宽图：原始宽度超过 WIDE 像素的图占满整个窗口宽度，避免缩小后字太小 ---------------------------

WIDE = 1800
FIGURE = re.compile(r'<figure class="diagram( wide)?" id="(fig-[\w-]+)">\s*<div class="frame">\s*'
                    r'<!--DIAGRAM:[\w-]+-->\s*<svg[^>]*viewBox="[\d.]+ [\d.]+ ([\d.]+)')


def tag_wide_figures():
    count = 0
    for name in sorted(f for f in os.listdir(ROOT) if f.endswith(".html")):
        path = os.path.join(ROOT, name)
        text = open(path, encoding="utf-8").read()

        def mark(m):
            nonlocal count
            wide = float(m.group(3)) > WIDE
            if wide != bool(m.group(1)):
                count += 1
            head = '<figure class="diagram%s" id="%s">' % (" wide" if wide else "", m.group(2))
            return head + m.group(0)[m.group(0).index(">") + 1:]

        tagged = FIGURE.sub(mark, text)
        if tagged != text:
            open(path, "w", encoding="utf-8").write(tagged)
    return count


if __name__ == "__main__":
    ok = builder.build(sys.argv[1:])
    if not sys.argv[1:]:
        print("figures using the full window width: switched %d" % tag_wide_figures())
    sys.exit(0 if ok else 1)
