#!/usr/bin/env python3
"""从知识库的类图脚本（tools/diagrams/chNN.py）生成 diagrams/chNN-class.puml。

用法（在 velox-kernel 目录下执行）：
    python3 tools/gen_class_puml.py            # 生成全部十章
    python3 tools/gen_class_puml.py 3 7        # 只生成第 3、7 章

生成规则：
- 节点与关系取自 chNN.py 的类模型，保证静态类图与交互式类图覆盖同一批类与关系；
- 每个类保留一行最短成员摘要（说明便签保留两行），完整成员见交互式类图；
- 版面方向（TD / LR）按各章实测最小宽度固定；
- 生成后运行 `python3 tools/build.py chNN-class ...` 重画 SVG 并写回页面。
"""
import contextlib
import importlib.util
import io
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KB = os.environ.get("KB_SKILL_ROOT", "/root/gfv/skills/velox-kernel-knowledge-base")
S2H = os.path.join(KB, "tools", "svg_to_html.py")
DIAGRAMS = os.path.join(ROOT, "diagrams")

# 各章实测宽度较小的版面方向（LR：left to right，TD：默认 top to bottom）
DIRECTION = {1: "LR", 2: "LR", 3: "LR", 4: "LR", 5: "LR", 6: "TD",
             7: "LR", 8: "TD", 9: "TD", 10: "TD"}
MAX_LINE = 40

# 知识库类图模型未收录、但旧版静态类图已画出的类与关系；补齐后静态图是模型与旧图的超集。
EXTRA_NODES = {
    6: [("FunctionEntry", "class", ["- shared_ptr<const Metadata>", "- FunctionFactory"])],
    7: [("LocalPlanner", "class", ["+ plan()"]),
        ("OperatorCtx", "class", ["- driverCtx_ : DriverCtx*"]),
        ("BlockingState", "class", ["+ setResume()"])],
}
EXTRA_EDGES = {
    6: [("SimpleFunctionRegistry", "FunctionEntry", "comp", "按逻辑签名存放"),
        ("FunctionEntry", "SimpleFunctionMetadata<Fun,TReturn,CC,Args...>", "assoc", "shared_ptr 持有")],
    7: [("Task", "LocalPlanner", "dep", "start() 中调用 plan()"),
        ("LocalPlanner", "DriverFactory", "dep", "plan() 新建"),
        ("OperatorCtx", "DriverCtx", "assoc", "driverCtx_"),
        ("BlockingState", "Driver", "assoc", "blockDriver 创建，持有 shared_ptr"),
        ("BlockingState", "Operator", "assoc", "算子指针")],
}


def load_s2h():
    spec = importlib.util.spec_from_file_location("s2h", S2H)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def logical_lines(raw):
    out = []
    for x in raw or []:
        if x.startswith((" ", "\t")) and out:
            out[-1] = out[-1].rstrip() + " " + x.strip()
        else:
            out.append(x)
    return out


def clean_line(text):
    text = text.split("//")[0].strip()
    text = text.replace("{", "(").replace("}", ")").replace('"', "'")
    text = re.sub(r"\s+", " ", text)
    if len(text) > MAX_LINE:
        text = text[:MAX_LINE - 1] + "…"
    return text


def alias_for(title, used, idx):
    base = re.sub(r"[^A-Za-z0-9_]", "_", title)
    base = re.sub(r"_+", "_", base).strip("_") or ("N%d" % idx)
    if base[0].isdigit():
        base = "N" + base
    name = base
    k = 2
    while name in used:
        name = "%s_%d" % (base, k)
        k += 1
    used.add(name)
    return name


def build_puml(ch, s2h):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        d, _svg = s2h.capture(os.path.join(KB, "tools", "diagrams", "ch%02d.py" % ch))
    model = s2h.build_model(d)

    lines = [
        "@startuml",
        "!pragma layout smetana",
        "hide empty members",
        "' 由 tools/gen_class_puml.py 从知识库 tools/diagrams/ch%02d.py 生成；" % ch,
        "' 每个类保留一行成员摘要，完整成员见 class-diagrams/ 下本章交互式类图。",
    ]
    if DIRECTION.get(ch) == "LR":
        lines.append("left to right direction")

    aliases = {}
    used = set()
    for i, n in enumerate(model["nodes"]):
        title = re.sub(r"^(struct|enum)\s+", "", n["title"]).replace('"', "'")
        a = alias_for(title, used, i)
        aliases[n["name"]] = a
        kind = n["kind"]
        members = [clean_line(x) for x in logical_lines(n["lines"]) if clean_line(x)]
        if kind == "note":
            members = members[:2]
            head = 'class "%s" as %s <<note>>' % (title, a)
        elif kind == "abstract":
            head = 'abstract class "%s" as %s' % (title, a)
            members = sorted(members, key=len)[:1]
        elif kind == "iface":
            head = 'interface "%s" as %s' % (title, a)
            members = sorted(members, key=len)[:1]
        elif kind == "enum":
            head = 'enum "%s" as %s' % (title, a)
            members = sorted(members, key=len)[:1]
        elif kind == "struct":
            head = 'class "%s" as %s <<struct>>' % (title, a)
            members = sorted(members, key=len)[:1]
        elif any(x == "functions" for x in n.get("st", [])):
            head = 'class "%s" as %s <<functions>>' % (title, a)
            members = sorted(members, key=len)[:1]
        else:
            head = 'class "%s" as %s' % (title, a)
            members = sorted(members, key=len)[:1]
        if members:
            lines.append(head + " {")
            for m in members:
                lines.append("  " + m)
            lines.append("}")
        else:
            lines.append(head)

    for title, kind, members in EXTRA_NODES.get(ch, []):
        a = alias_for(title, used, len(aliases))
        aliases[title] = a
        head = ('interface "%s" as %s' if kind == "iface" else 'class "%s" as %s') % (title, a)
        if members:
            lines.append(head + " {")
            for m in members[:1]:
                lines.append("  " + clean_line(m))
            lines.append("}")
        else:
            lines.append(head)

    all_edges = list(model["edges"]) + [
        {"kind": k, "src": src, "dst": dst, "label": lab}
        for src, dst, k, lab in EXTRA_EDGES.get(ch, [])
    ]
    for e in all_edges:
        s, t = aliases.get(e["src"]), aliases.get(e["dst"])
        if not s or not t:
            continue
        lab = (e["label"] or "").replace('"', "'").replace("\n", " ")
        suffix = (" : " + lab) if lab else ""
        if e["kind"] == "inh":
            lines.append("%s <|-- %s%s" % (s, t, suffix))
        elif e["kind"] == "comp":
            lines.append("%s *-- %s%s" % (s, t, suffix))
        elif e["kind"] == "assoc":
            lines.append("%s --> %s%s" % (s, t, suffix))
        else:
            lines.append("%s ..> %s%s" % (s, t, suffix))
    lines.append("@enduml")
    return "\n".join(lines) + "\n"


def main(argv):
    s2h = load_s2h()
    chapters = [int(x) for x in argv] if argv else list(range(1, 11))
    for ch in chapters:
        text = build_puml(ch, s2h)
        out = os.path.join(DIAGRAMS, "ch%02d-class.puml" % ch)
        with open(out, "w", encoding="utf-8") as f:
            f.write(text)
        print("wrote %s (%d lines)" % (os.path.relpath(out, ROOT), text.count("\n")))


if __name__ == "__main__":
    main(sys.argv[1:])
