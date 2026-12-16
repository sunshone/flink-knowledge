#!/usr/bin/env python3
"""生成图，并把图写回页面。

    python3 tools/build.py            # 重新生成全部图，并重写所有页面里的标记块
    python3 tools/build.py NAME ...   # 只重画指定的图

UML 图（类图、时序图、活动图、组件图）用 PlantUML 画，源文件是 diagrams/<图名>.puml。
需要 Java 和 PlantUML；类图和组件图使用 PlantUML 内置的布局引擎（源文件里的 `!pragma layout smetana`），不需要 Graphviz。
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SKILL_SCRIPTS = os.environ.get("SKILL_SCRIPTS", "/root/gfv/.opencode/skills/flink-operator-html-analysis/scripts")

sys.path.insert(0, SKILL_SCRIPTS)

from pagebuild import PageBuilder  # noqa: E402

builder = PageBuilder(root=ROOT, flink_repo=os.environ.get("VELOX_REPO", "/root/gfv/repos/velox/velox"))
# 本项目没有算子实跑，页面也不读取实跑输出，所以把读取实跑结果的入口换成空结果。
builder.demo = lambda: {"__order__": []}

for _puml in sorted(os.listdir(os.path.join(ROOT, "diagrams"))):
    if _puml.endswith(".puml"):
        builder.uml(_puml[:-len(".puml")], "diagrams/" + _puml)

# 原始宽度超过 WIDE 像素的图占满整个窗口宽度，避免缩小后字太小
WIDE = 1800
FIGURE = re.compile(r'<figure class="diagram( wide)?" id="(fig-[\w-]+)">\s*<div class="frame">\s*'
                    r'<!--DIAGRAM:[\w-]+-->\s*<svg[^>]*viewBox="[-\d.]+ [-\d.]+ ([\d.]+)')


def tag_wide_figures():
    switched = 0
    for name in sorted(f for f in os.listdir(ROOT) if f.endswith(".html")):
        path = os.path.join(ROOT, name)
        text = open(path, encoding="utf-8").read()

        def mark(m):
            nonlocal switched
            wide = float(m.group(3)) > WIDE
            if wide != bool(m.group(1)):
                switched += 1
            head = '<figure class="diagram%s" id="%s">' % (" wide" if wide else "", m.group(2))
            return head + m.group(0)[m.group(0).index(">") + 1:]

        tagged = FIGURE.sub(mark, text)
        if tagged != text:
            open(path, "w", encoding="utf-8").write(tagged)
    return switched


if __name__ == "__main__":
    ok = builder.build(sys.argv[1:])
    if not sys.argv[1:]:
        print("figures using the full window width: switched %d" % tag_wide_figures())
    sys.exit(0 if ok else 1)
