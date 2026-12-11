#!/usr/bin/env python3
"""Rasterizes the generated SVG diagrams to PNG without a browser (Pillow only).

    python3 tools/preview.py [name ...]        # writes diagrams/preview/<name>.png

Only the SVG subset produced by svgkit is understood (rect, line, polyline, simple
polygon paths, text). No CJK font is needed: CJK characters are drawn as grey
placeholders one em wide, which is enough to check the layout.
"""

import os
import re
import sys
import xml.etree.ElementTree as ET

from PIL import Image, ImageDraw, ImageFont

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from svgkit import is_wide  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FONT_DIR = "/usr/share/fonts/dejavu"
FONTS = {}


def font(mono, bold, italic, size):
    key = (mono, bold, italic, round(size))
    if key not in FONTS:
        name = "DejaVuSansMono" if mono else "DejaVuSans"
        style = "Bold" if bold and not italic else "Oblique" if italic else "Bold" if bold else ""
        path = os.path.join(FONT_DIR, "%s-%s.ttf" % (name, style) if style else os.path.join(FONT_DIR, name + ".ttf"))
        FONTS[key] = ImageFont.truetype(path, max(6, int(round(size))))
    return FONTS[key]


def color(value, default=None):
    if value in (None, "none"):
        return default
    return value


def parse_points(s):
    nums = [float(v) for v in re.findall(r"-?\d+\.?\d*", s)]
    return list(zip(nums[0::2], nums[1::2]))


def parse_path(d):
    tokens = re.findall(r"[MLZ]|-?\d+\.?\d*", d)
    pts = []
    i = 0
    while i < len(tokens):
        if tokens[i] in ("M", "L"):
            pts.append((float(tokens[i + 1]), float(tokens[i + 2])))
            i += 3
        else:
            i += 1
    return pts


def arrow(draw, pts, kind, stroke):
    (x1, y1), (x2, y2) = pts[-2], pts[-1]
    import math
    ang = math.atan2(y2 - y1, x2 - x1)
    size = 11

    def rot(dx, dy):
        return (x2 + dx * math.cos(ang) - dy * math.sin(ang), y2 + dx * math.sin(ang) + dy * math.cos(ang))

    if kind.endswith("-arrow"):
        poly = [rot(-size, -4.5), rot(0, 0), rot(-size, 4.5)]
        draw.polygon(poly, fill=stroke)
    elif kind.endswith("-open"):
        draw.line([rot(-size, -5), rot(0, 0), rot(-size, 5)], fill=stroke, width=2)
    elif kind.endswith("-tri"):
        poly = [rot(-size - 2, -6), rot(0, 0), rot(-size - 2, 6)]
        draw.polygon(poly, fill="white", outline=stroke)
        draw.line(poly + [poly[0]], fill=stroke, width=1)


def draw_text(draw, text, x, y, anchor, mono, bold, italic, size, fill):
    f = font(mono, bold, italic, size)
    widths = [size if is_wide(ch) else f.getlength(ch) for ch in text]
    total = sum(widths)
    left = x - total if anchor == "end" else x - total / 2 if anchor == "middle" else x
    for ch, w in zip(text, widths):
        if is_wide(ch):
            draw.rectangle([left + 1, y - size * 0.86, left + w - 1, y + size * 0.12], outline=(203, 213, 225))
        elif ch.strip():
            draw.text((left, y), ch, font=f, fill=fill, anchor="ls")
        left += w


def render(name, scale=1.0):
    src = os.path.join(ROOT, "diagrams", name + ".svg")
    root = ET.parse(src).getroot()
    ns = "{http://www.w3.org/2000/svg}"
    vb = [float(v) for v in root.get("viewBox").split()]
    w, h = int(vb[2] * scale), int(vb[3] * scale)
    img = Image.new("RGB", (w, h), "white")
    draw = ImageDraw.Draw(img)

    def sc(v):
        return float(v) * scale

    def walk(el, inherit):
        tag = el.tag.replace(ns, "")
        attrs = dict(inherit)
        attrs.update(el.attrib)
        if tag == "style":
            return
        if tag == "rect":
            box = [sc(el.get("x", 0)), sc(el.get("y", 0)), sc(el.get("x", 0)) + sc(el.get("width")), sc(el.get("y", 0)) + sc(el.get("height"))]
            fill = el.get("fill") if el.get("fill") not in (None, "none") else None
            stroke = color(el.get("stroke"))
            width = max(1, int(round(float(el.get("stroke-width", 1)) * scale)))
            if el.get("stroke-dasharray"):
                fill = fill if fill != "white" else (248, 250, 252)
            if float(el.get("width")) < 1 or float(el.get("height")) < 1:
                return
            rx = sc(el.get("rx", 0))
            if rx > 0:
                draw.rounded_rectangle(box, radius=rx, fill=fill, outline=stroke, width=width)
            else:
                draw.rectangle(box, fill=fill, outline=stroke, width=width)
        elif tag == "line":
            pts = [(sc(el.get("x1")), sc(el.get("y1"))), (sc(el.get("x2")), sc(el.get("y2")))]
            draw.line(pts, fill=color(el.get("stroke"), (71, 85, 105)), width=max(1, int(round(float(el.get("stroke-width", 1)) * scale))))
        elif tag == "polyline":
            pts = [(sc(x), sc(y)) for x, y in parse_points(el.get("points"))]
            stroke = color(el.get("stroke"), (71, 85, 105))
            width = max(1, int(round(float(el.get("stroke-width", 1.2)) * scale)))
            dashed = bool(el.get("stroke-dasharray"))
            for p, q in zip(pts, pts[1:]):
                if dashed:
                    draw.line([p, q], fill=stroke, width=width)
                    # erase dashes to mimic a dashed line
                    import math
                    length = math.hypot(q[0] - p[0], q[1] - p[1])
                    step = 10 * scale
                    pos = 5 * scale
                    while pos < length:
                        t0, t1 = pos / length, min(1, (pos + 4 * scale) / length)
                        a = (p[0] + (q[0] - p[0]) * t0, p[1] + (q[1] - p[1]) * t0)
                        b = (p[0] + (q[0] - p[0]) * t1, p[1] + (q[1] - p[1]) * t1)
                        draw.line([a, b], fill="white", width=width + 2)
                        pos += step
                else:
                    draw.line([p, q], fill=stroke, width=width)
            marker = el.get("marker-end")
            if marker and len(pts) >= 2:
                arrow(draw, pts, marker[5:-1], stroke)
        elif tag == "path":
            pts = [(sc(x), sc(y)) for x, y in parse_path(el.get("d"))]
            fill = el.get("fill") if el.get("fill") not in (None, "none") else None
            stroke = color(el.get("stroke"))
            if fill or stroke:
                if len(pts) >= 2:
                    draw.polygon(pts, fill=fill, outline=stroke)
                    if stroke:
                        draw.line(pts + [pts[0]], fill=stroke, width=1)
        elif tag == "text":
            cls = el.get("class", "t")
            size = float(el.get("font-size", "11.5" if cls == "c" else "11" if cls == "s" else "12.5").replace("px", "")) * scale
            bold = el.get("font-weight") == "600" or cls in ("h", "b")
            italic = el.get("font-style") == "italic"
            x, y = sc(el.get("x")), sc(el.get("y"))
            anchor = el.get("text-anchor", "start")
            fill = color(el.get("fill"), (31, 41, 55))
            if el.get("fill") is None and cls == "s":
                fill = (100, 116, 139)
            spans = [s for s in el if s.tag.replace(ns, "") == "tspan"]
            if spans:
                left = x
                for s in spans:
                    left = sc(s.get("x", left))
                    scls = s.get("class", "t")
                    ssize = float(s.get("font-size", "11.5" if scls == "c" else "12.5").replace("px", "")) * scale
                    draw_text(draw, s.text or "", left, y, "start", scls == "c", bold, italic, ssize, fill)
                    f = font(scls == "c", bold, italic, ssize)
                    left += sum(ssize if is_wide(ch) else f.getlength(ch) for ch in (s.text or ""))
            else:
                draw_text(draw, el.text or "", x, y, anchor, cls == "c", bold, italic, size, fill)
        for child in el:
            walk(child, attrs)

    for child in root:
        walk(child, {})
    out_dir = os.path.join(ROOT, "diagrams", "preview")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, name + ".png")
    img.save(out)
    return out


if __name__ == "__main__":
    names = sys.argv[1:] or sorted(f[:-4] for f in os.listdir(os.path.join(ROOT, "diagrams")) if f.endswith(".svg"))
    for n in names:
        print(render(n))
