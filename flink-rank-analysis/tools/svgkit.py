"""Small SVG drawing kit for the diagrams of this project: UML class boxes, sequence
diagrams and flow charts.

Every box is sized from an estimate of the text width (monospace: 0.63em per ASCII
character, 1em per CJK character), so the layout does not depend on the fonts that
happen to be installed. render() finally verifies that no text leaves its box.
"""

import math
from html import escape

MONO = "'JetBrains Mono','SFMono-Regular',Menlo,Consolas,'Liberation Mono','Noto Sans Mono CJK SC',monospace"
SANS = "'Noto Sans SC','PingFang SC','Microsoft YaHei','Source Han Sans SC','Helvetica Neue',Arial,sans-serif"

INK = "#1f2937"
LINE = "#475569"
MUTED = "#64748b"
GRID = "#e2e8f0"
WARNINGS = []

PALETTE = {
    "class": "#dbeafe",
    "abstract": "#e0e7ff",
    "interface": "#fef3c7",
    "enum": "#ede9fe",
    "object": "#fce7f3",
    "external": "#f1f5f9",
    "rule": "#fbcfe8",
    "util": "#fef9c3",
    "operator": "#ccfbf1",
    "state": "#ffedd5",
}


def is_wide(ch):
    o = ord(ch)
    return (
        0x2E80 <= o <= 0x9FFF
        or 0xAC00 <= o <= 0xD7AF
        or 0xF900 <= o <= 0xFAFF
        or 0xFE30 <= o <= 0xFE4F
        or 0xFF00 <= o <= 0xFFEF
        or 0x2000 <= o <= 0x206F
        or 0x2190 <= o <= 0x2BFF
        or 0x2460 <= o <= 0x24FF
    )


def text_width(text, size, mono=True, bold=False):
    w = 0.0
    for ch in text:
        w += 1.0 if is_wide(ch) else (0.63 if mono else 0.6)
    if bold:
        w *= 1.04
    return w * size * 1.03


def rich_width(line, size):
    """Width of a line where `backticks` mark monospace fragments."""
    total = 0.0
    for i, seg in enumerate(line.split("`")):
        if seg:
            total += text_width(seg, size, mono=(i % 2 == 1))
    return total


def rich_spans(line):
    return [(seg, i % 2 == 1) for i, seg in enumerate(line.split("`")) if seg]


class Canvas:
    """Collects SVG fragments and finally renders one <svg> element."""

    def __init__(self, uid, title=None):
        self.uid = uid
        self.title = title
        self.parts = []
        self.rects = []  # (x, y, w, h) of the boxes that may contain text
        self.texts = []  # (x, y, w, size, text) for the overflow check
        self.warnings = []
        self.pending_labels = []  # edge labels, drawn after the boxes so that nothing covers them
        self.label_rects = []  # (x0, y0, x1, y1, text, owner) of the drawn edge labels
        self.segments = []  # ((x1, y1), (x2, y2), owner) of every line, for the overlap checks
        self.edge_names = {}  # owner -> "Source -> Target label", for readable warnings
        self._owner = 0

    def add(self, fragment):
        self.parts.append(fragment)

    def rect(self, x, y, w, h, fill="#ffffff", stroke=LINE, sw=1.2, rx=0, dash=None,
             container=True, extra=""):
        dash_attr = ' stroke-dasharray="%s"' % dash if dash else ""
        self.add(
            '<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="%s" fill="%s" stroke="%s" '
            'stroke-width="%s"%s %s/>' % (x, y, w, h, rx, fill, stroke, sw, dash_attr, extra))
        if container:
            self.rects.append((x, y, w, h))

    def line(self, x1, y1, x2, y2, stroke=LINE, sw=1.2, dash=None, owner=None):
        dash_attr = ' stroke-dasharray="%s"' % dash if dash else ""
        self.add('<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="%s"%s/>'
                 % (x1, y1, x2, y2, stroke, sw, dash_attr))
        self._register(x1, y1, x2, y2, owner)

    def _register(self, x1, y1, x2, y2, owner):
        if owner is not None and (abs(x1 - x2) > 0.5 or abs(y1 - y2) > 0.5):
            self.segments.append(((x1, y1), (x2, y2), owner))

    def new_owner(self):
        """A key that ties the lines and the label of one edge together."""
        self._owner += 1
        return self._owner

    def polyline(self, pts, stroke=LINE, sw=1.3, dash=None, marker_end=None, fill="none", owner=None):
        dash_attr = ' stroke-dasharray="%s"' % dash if dash else ""
        marker = ' marker-end="url(#%s)"' % (self.uid + "-" + marker_end) if marker_end else ""
        d = " ".join("%.1f,%.1f" % p for p in pts)
        self.add('<polyline points="%s" fill="%s" stroke="%s" stroke-width="%s"%s%s '
                 'stroke-linejoin="round"/>' % (d, fill, stroke, sw, dash_attr, marker))
        if owner is not None:
            for p, q in zip(pts, pts[1:]):
                self._register(p[0], p[1], q[0], q[1], owner)

    def text(self, x, y, s, cls="t", anchor="start", fill=None, bold=False, italic=False,
             size=None, rotate=None):
        attrs = ' class="%s"' % cls
        if anchor != "start":
            attrs += ' text-anchor="%s"' % anchor
        if fill:
            attrs += ' fill="%s"' % fill
        if bold:
            attrs += ' font-weight="600"'
        if italic:
            attrs += ' font-style="italic"'
        if size:
            attrs += ' font-size="%.1fpx"' % size
        if rotate is not None:
            attrs += ' transform="rotate(%s %.1f %.1f)"' % (rotate, x, y)
        self.add('<text x="%.1f" y="%.1f"%s>%s</text>' % (x, y, attrs, escape(s)))

    def measured_text(self, x, y, s, size, cls="t", anchor="start", **kw):
        """text() that takes part in the overflow check (x is the left edge)."""
        self.text(x, y, s, cls, anchor, **kw)
        self.texts.append((x, y, text_width(s, size, mono=(cls == "c")), size, s))

    def rich(self, x, y, line, size, anchor="start", bold=False, fill=None, check=True):
        """A line of text in which `backticks` switch to monospace."""
        spans = rich_spans(line)
        total = rich_width(line, size)
        left = x - (total if anchor == "end" else total / 2 if anchor == "middle" else 0)
        attrs = ""
        if bold:
            attrs += ' font-weight="600"'
        if fill:
            attrs += ' fill="%s"' % fill
        out = ['<text x="%.1f" y="%.1f"%s>' % (left, y, attrs)]
        cx = left
        for seg, mono in spans:
            out.append('<tspan x="%.1f" class="%s">%s</tspan>' % (cx, "c" if mono else "t", escape(seg)))
            cx += text_width(seg, size, mono=mono)
        out.append("</text>")
        self.add("".join(out))
        if check:
            self.texts.append((left, y, total, size, line))

    def label(self, x, y, s, size=11.5, mono=True, anchor="middle", fill=INK, bold=False,
              bg="#ffffff", pad=3, owner=None):
        """Draw an edge label now (use defer_label for lines that belong to boxes)."""
        w = text_width(s, size, mono=mono, bold=bold)
        h = size + 2 * pad
        left = x - (w / 2 if anchor == "middle" else w if anchor == "end" else 0)
        rect = (left - pad, y - size - 2, left + w + pad, y - size - 2 + h)
        self.add('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="%s"/>' %
                 (rect[0], rect[1], w + 2 * pad, h, bg))
        self.text(left if anchor == "start" else x, y, s, "c" if mono else "t", anchor, fill=fill, bold=bold, size=size)
        self.label_rects.append((rect[0], rect[1], rect[2], rect[3], s, owner))

    def defer_label(self, x, y, s, size=11.5, mono=False, anchor="middle", fill=INK, bold=False,
                    bg="#ffffff", pad=3, owner=None):
        """Remember an edge label; flush_labels() draws it once all boxes exist."""
        self.pending_labels.append((x, y, s, size, mono, anchor, fill, bold, bg, pad, owner))

    def flush_labels(self):
        for args in self.pending_labels:
            self.label(*args)
        self.pending_labels = []

    def note(self, x, y, lines, width=None, fill="#fefce8", stroke="#ca8a04", size=11.5,
             title=None):
        w = width or (max(rich_width(l, size) for l in lines) + 22)
        h = len(lines) * 15 + 10
        fold = 9
        d = ("M%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f Z" % (
            x, y, x + w - fold, y, x + w, y + fold, x + w, y + h, x, y + h, x, y, x, y))
        self.add('<path d="%s" fill="%s" stroke="%s" stroke-width="1"/>' % (d, fill, stroke))
        self.add('<path d="M%.1f,%.1f L%.1f,%.1f L%.1f,%.1f" fill="none" stroke="%s" stroke-width="1"/>'
                 % (x + w - fold, y, x + w - fold, y + fold, x + w, y + fold, stroke))
        self.rects.append((x, y, w, h))
        cy = y + 15
        for i, l in enumerate(lines):
            self.rich(x + 10, cy, l, size, bold=(title is not None and i == 0))
            cy += 15
        return (x, y, w, h)

    def render(self, w, h):
        self._check_overflow()
        WARNINGS.extend("%s: %s" % (self.uid, w) for w in self.warnings)
        defs = (
            '<defs>'
            '<marker id="%s-arrow" viewBox="0 0 12 12" refX="11" refY="6" markerWidth="11" markerHeight="11" '
            'markerUnits="userSpaceOnUse" orient="auto"><path d="M0.5,1 L11,6 L0.5,11 Z" fill="%s"/></marker>'
            '<marker id="%s-open" viewBox="0 0 12 12" refX="10" refY="6" markerWidth="12" markerHeight="12" '
            'markerUnits="userSpaceOnUse" orient="auto"><path d="M1,1 L10,6 L1,11" fill="none" stroke="%s" '
            'stroke-width="1.3"/></marker>'
            '<marker id="%s-tri" viewBox="0 0 14 12" refX="13" refY="6" markerWidth="15" markerHeight="13" '
            'markerUnits="userSpaceOnUse" orient="auto"><path d="M1,1.2 L12.5,6 L1,10.8 Z" fill="#ffffff" '
            'stroke="%s" stroke-width="1.2"/></marker>'
            '<marker id="%s-diam" viewBox="0 0 14 10" refX="13" refY="5" markerWidth="14" markerHeight="10" '
            'markerUnits="userSpaceOnUse" orient="auto"><path d="M1,1.5 L6.5,5 L1,8.5 Z M7.5,5 L13,1.5 L13,8.5 Z" '
            'fill="#ffffff" stroke="%s" stroke-width="1.1"/></marker>'
            '</defs>' % (
                self.uid, LINE, self.uid, LINE, self.uid, LINE, self.uid, LINE))
        style = (
            '<style>text{font-family:%s;fill:%s;font-size:12.5px}'
            '#%s .c{font-family:%s;font-size:11.5px}'
            '#%s .s{font-size:11px;fill:%s}'
            '#%s .b{font-size:14px;font-weight:600}'
            '#%s .h{font-size:12.5px;font-weight:600}'
            '#%s .hc{font-family:%s;font-size:13px;font-weight:600}'
            '</style>' % (SANS, INK, self.uid, MONO, self.uid, MUTED, self.uid, self.uid, self.uid, MONO))
        title = ""
        if self.title:
            self.parts.insert(0, '<rect x="0" y="0" width="%d" height="%d" fill="#ffffff"/>' % (w, h))
            self.add('<text x="16" y="22" class="b">%s</text>' % escape(self.title))
        else:
            self.parts.insert(0, '<rect x="0" y="0" width="%d" height="%d" fill="#ffffff"/>' % (w, h))
        return (
            '<svg class="diagram-svg" id="%s" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" '
            'width="%d" height="%d" role="img" aria-label="%s">%s%s%s</svg>'
            % (self.uid, w, h, w, h, escape(self.title or self.uid), defs, style, "".join(self.parts)))

    @staticmethod
    def _hits_rect(p, q, rect):
        """Does the segment p-q touch the rectangle (a closed form, edges included)?"""
        (x1, y1), (x2, y2) = p, q
        rx0, ry0, rx1, ry1 = rect
        if max(x1, x2) < rx0 or min(x1, x2) > rx1 or max(y1, y2) < ry0 or min(y1, y2) > ry1:
            return False
        # Liang-Barsky with an open rectangle: the segment is a hit unless it only touches the border
        dx, dy = x2 - x1, y2 - y1
        t0, t1 = 0.0, 1.0
        for pp, qq in ((-dx, x1 - rx0), (dx, rx1 - x1), (-dy, y1 - ry0), (dy, ry1 - y1)):
            if pp == 0:
                if qq < 0:
                    return False
                continue
            t = qq / pp
            if pp < 0:
                t0 = max(t0, t)
            else:
                t1 = min(t1, t)
            if t0 > t1:
                return False
        return t1 - t0 > 1e-6

    def _check_diagram(self):
        """Labels must stay readable: no box, other label or foreign line on top of them, and
        lines of different edges must not run on top of each other."""
        def inter(a, b):
            return a[0] < b[2] and b[0] < a[2] and a[1] < b[3] and b[1] < a[3]

        boxes = [(rx, ry, rx + rw, ry + rh) for rx, ry, rw, rh in self.rects]
        for i, (lx0, ly0, lx1, ly1, text, owner) in enumerate(self.label_rects):
            rect = (lx0, ly0, lx1, ly1)
            if any(inter(rect, b) for b in boxes):
                self.warnings.append("label %r is covered by a box" % text)
            for j, o in enumerate(self.label_rects):
                if j > i and inter(rect, o[:4]):
                    self.warnings.append("label %r overlaps label %r" % (text, o[4]))
            for p, q, seg_owner in self.segments:
                if seg_owner == owner:
                    continue
                if self._hits_rect(p, q, rect):
                    self.warnings.append("label %r is crossed by the line of %s" % (
                        text, self.edge_names.get(seg_owner, "a tree")))
                    break
        for i, (p, q, o1) in enumerate(self.segments):
            for p2, q2, o2 in self.segments[i + 1:]:
                if o1 == o2:
                    continue
                vertical = abs(p[0] - q[0]) < 0.5 and abs(p2[0] - q2[0]) < 0.5 and abs(p[0] - p2[0]) < 1.5
                horizontal = abs(p[1] - q[1]) < 0.5 and abs(p2[1] - q2[1]) < 0.5 and abs(p[1] - p2[1]) < 1.5
                if not (vertical or horizontal):
                    continue
                lo1, hi1 = sorted((p[1], q[1]) if vertical else (p[0], q[0]))
                lo2, hi2 = sorted((p2[1], q2[1]) if vertical else (p2[0], q2[0]))
                if min(hi1, hi2) - max(lo1, lo2) > 3:
                    where = ("y=%d..%d" % (max(lo1, lo2), min(hi1, hi2))) if vertical else (
                        "x=%d..%d" % (max(lo1, lo2), min(hi1, hi2)))
                    self.warnings.append("lines overlap (%s): %s | %s" % (
                        where, self.edge_names.get(o1, "a tree"), self.edge_names.get(o2, "a tree")))

    def _check_overflow(self):
        self._check_diagram()
        for x, y, w, size, s in self.texts:
            box = (x - 1, y - size + 1, w + 2, size + 3)  # rough bounding box
            for rx, ry, rw, rh in self.rects:
                if rx <= box[0] <= rx + rw and ry <= box[1] <= ry + rh:
                    if box[0] < rx or box[2] + box[0] > rx + rw or box[1] < ry or box[1] + box[3] > ry + rh:
                        self.warnings.append("text leaves its box: %r" % s)
                    break


# ----------------------------------------------------------------------------------------
# UML class boxes
# ----------------------------------------------------------------------------------------

class UmlClass:
    NAME_SIZE = 13
    MEM_SIZE = 11.5
    LH = 15.5

    def __init__(self, name, members=(), methods=(), kind="class", stereo=None, fill=None):
        self.name = name
        self.members = list(members)
        self.methods = list(methods)
        self.kind = kind
        if stereo is None:
            stereo = {"interface": "«interface»", "enum": "«enumeration»", "object": "«object»"}.get(kind)
        self.stereo = stereo
        self.fill = fill or PALETTE.get(kind, PALETTE["class"])
        self.x = self.y = 0
        self.header = 25 + (14 if self.stereo else 0)
        widths = [text_width(name, self.NAME_SIZE, mono=True, bold=True)]
        if self.stereo:
            widths.append(text_width(self.stereo, 11))
        widths += [text_width(m, self.MEM_SIZE) for m in self.members + self.methods]
        self.w = math.ceil(max(widths)) + 20
        self.h = self.header
        if self.members:
            self.h += 13 + len(self.members) * self.LH + 5
        if self.methods:
            self.h += 14 + len(self.methods) * self.LH + 4

    def place(self, x, y):
        self.x, self.y = x, y
        return self

    @property
    def right(self):
        return self.x + self.w

    @property
    def bottom(self):
        return self.y + self.h

    def anchor(self, side, t=0.5):
        if side == "top":
            return (self.x + self.w * t, self.y)
        if side == "bottom":
            return (self.x + self.w * t, self.bottom)
        if side == "left":
            return (self.x, self.y + self.h * t)
        return (self.right, self.y + self.h * t)

    def draw(self, c):
        stroke = LINE if self.kind != "external" else "#94a3b8"
        dash = "5 3" if self.kind == "external" else None
        c.rect(self.x, self.y, self.w, self.h, fill="#ffffff", stroke=stroke, dash=dash)
        c.rect(self.x, self.y, self.w, self.header, fill=self.fill, stroke=stroke, dash=dash, container=False)
        cx = self.x + self.w / 2
        if self.stereo:
            c.text(cx, self.y + 13, self.stereo, "s", "middle")
            c.text(cx, self.y + 27, self.name, "hc", "middle", italic=(self.kind == "abstract"))
        else:
            c.text(cx, self.y + 17, self.name, "hc", "middle", italic=(self.kind == "abstract"))
        y = self.y + self.header
        if self.members:
            y += 13
            for m in self.members:
                c.measured_text(self.x + 10, y, m, self.MEM_SIZE, "c")
                y += self.LH
            y += 5
            c.line(self.x, y, self.right, y, stroke=stroke, sw=0.8)
        if self.methods:
            y += 14
            for m in self.methods:
                c.measured_text(self.x + 10, y, m, self.MEM_SIZE, "c")
                y += self.LH
        self.name_pos = (cx, self.y + self.header - 9)
        return self


def route(p1, s1, p2, s2, src=None, dst=None, r=22):
    """Orthogonal polyline leaving p1 through side s1 and entering p2 through side s2."""
    x1, y1 = p1
    x2, y2 = p2
    pts = [p1]
    vertical = {"top", "bottom"}
    if s1 in vertical and s2 in vertical:
        if (s1 == "bottom" and s2 == "top" and y2 >= y1) or (s1 == "top" and s2 == "bottom" and y2 <= y1):
            my = (y1 + y2) / 2
        else:
            my = max(y1, y2) + r if "bottom" in (s1, s2) else min(y1, y2) - r
        pts += [(x1, my), (x2, my)]
    elif s1 not in vertical and s2 not in vertical:
        if (s1 == "right" and s2 == "left" and x2 >= x1) or (s1 == "left" and s2 == "right" and x2 <= x1):
            mx = (x1 + x2) / 2
        else:
            mx = max(x1, x2) + r if "right" in (s1, s2) else min(x1, x2) - r
        pts += [(mx, y1), (mx, y2)]
    elif s1 in vertical:
        # leave vertically, enter horizontally
        ok = (s2 == "left" and x1 <= x2 - r) or (s2 == "right" and x1 >= x2 + r)
        if ok:
            pts.append((x1, y2))
        else:
            ym = max(y1, (dst.bottom if dst else y2)) + r if s1 == "bottom" else min(y1, (dst.y if dst else y2)) - r
            xm = x2 - r if s2 == "left" else x2 + r
            pts += [(x1, ym), (xm, ym), (xm, y2)]
    else:
        # leave horizontally, enter vertically
        ok = (s2 == "top" and y1 <= y2 - r) or (s2 == "bottom" and y1 >= y2 + r)
        if ok:
            pts.append((x2, y1))
        else:
            xm = max(x1, (dst.right if dst else x2)) + r if s1 == "right" else min(x1, (dst.x if dst else x2)) - r
            ym = y2 - r if s2 == "top" else y2 + r
            pts += [(xm, y1), (xm, ym), (x2, ym)]
    pts.append(p2)
    out = [pts[0]]
    for p in pts[1:]:
        if abs(p[0] - out[-1][0]) > 0.5 or abs(p[1] - out[-1][1]) > 0.5:
            out.append(p)
    return out


def point_along(pts, frac):
    lengths = [math.hypot(b[0] - a[0], b[1] - a[1]) for a, b in zip(pts, pts[1:])]
    total = sum(lengths) or 1
    target = total * frac
    walked = 0.0
    for (a, b), seg in zip(zip(pts, pts[1:]), lengths):
        if walked + seg >= target and seg > 0:
            t = (target - walked) / seg
            return (a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t)
        walked += seg
    return pts[-1]


def uml_edge(c, src, dst, kind="ext", a="bottom", b="top", ta=0.5, tb=0.5, label=None,
             tlabel=0.5, dx=0, dy=-5, label_anchor="middle", extra=None, r=22):
    """kind: ext (generalization), impl (realization), dep (dependency), create, assoc."""
    pts = route(src.anchor(a, ta), a, dst.anchor(b, tb), b, src, dst, r=r)
    dashed = kind in ("impl", "dep", "create")
    marker = {"ext": "tri", "impl": "tri", "dep": "open", "create": "open", "assoc": "open"}.get(kind)
    owner = c.new_owner()
    c.edge_names[owner] = "%s -> %s %s" % (src.name, dst.name, label or "")
    c.polyline(pts, dash="6 4" if dashed else None, marker_end=marker, owner=owner)
    if label:
        px, py = point_along(pts, tlabel)
        c.defer_label(px + dx, py + dy, label, mono=False, anchor=label_anchor, owner=owner)
    if extra:
        px, py = point_along(pts, tlabel)
        c.defer_label(px + dx, py + dy + 14, extra, mono=True, anchor=label_anchor, owner=owner)
    return pts


def overlap(boxes, names=None):
    bad = []
    for i in range(len(boxes)):
        for j in range(i + 1, len(boxes)):
            a, b = boxes[i], boxes[j]
            if a.x < b.right and b.x < a.right and a.y < b.bottom and b.y < a.bottom:
                bad.append((names[i] if names else i, names[j] if names else j))
    return bad


def package(c, x, y, w, h, title, fill="#f8fafc", stroke="#cbd5e1"):
    """A light frame with a name tab; boxes are drawn on top of it."""
    tab = text_width(title, 11.5) + 20
    c.add('<path d="M%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f Z" fill="%s" '
          'stroke="%s" stroke-width="1"/>' % (
              x, y, x + tab, y, x + tab + 8, y + 18, x + w, y + 18, x + w, y + h, x, y + h, x, y,
              fill, stroke))
    c.text(x + 10, y + 13, title, "s", bold=True)


# ----------------------------------------------------------------------------------------
# Sequence diagram
# ----------------------------------------------------------------------------------------

class Sequence:
    """Participants top-down time line. Messages: msg (call), ret (reply), self, note,
    and combined fragments begin(op, guard) / branch(label) / end()."""

    LABEL = 11.5

    def __init__(self, uid, title=None):
        self.c = Canvas(uid, title)
        self.uid = uid
        self.title = title
        self.parts = []
        self.order = []
        self.meta = {}

    def p(self, name, label=None, stereo=None):
        self.order.append(name)
        self.meta[name] = {"label": label or name, "stereo": stereo}
        return name

    def msg(self, src, dst, text):
        self.parts.append(("msg", src, dst, text))

    def ret(self, src, dst, text):
        self.parts.append(("ret", src, dst, text))

    def self_(self, src, text):
        self.parts.append(("self", src, text))

    def note(self, target, lines, width=None):
        self.parts.append(("note", target, lines, width))

    def begin(self, op, guard=""):
        self.parts.append(("begin", op, guard))

    def branch(self, label="[else]"):
        self.parts.append(("branch", label))

    def end(self):
        self.parts.append(("end",))

    def render(self, left=26, gap=92, top=None):
        c = self.c
        top = 36 if self.title else 14
        xs = {}
        x = left
        for name in self.order:
            m = self.meta[name]
            w = max(text_width(m["label"], 12.5, mono=True, bold=True),
                    text_width(m["stereo"], 11) if m["stereo"] else 0) + 24
            x += w / 2
            xs[name] = x
            x += w / 2 + gap
        width = x - gap + left
        # widen the canvas when a message label would stick out on the left or on the right
        need_left = need_right = 0.0
        for item in self.parts:
            if item[0] in ("msg", "ret"):
                mid = (xs[item[1]] + xs[item[2]]) / 2
                half = rich_width(item[3], self.LABEL) / 2
                need_left = max(need_left, left - 12 - (mid - half))
                need_right = max(need_right, mid + half + 12 - width)
            elif item[0] == "self":
                need_right = max(need_right, xs[item[1]] + 42 + rich_width(item[2], self.LABEL) + 16 - width)
            elif item[0] == "note":
                target, lines, w = item[1], item[2], item[3]
                if not isinstance(target, tuple):
                    nw = w or (max(rich_width(l, 11.5) for l in lines) + 22)
                    need_right = max(need_right, xs[target] + 12 + nw + 10 - width)
        for name in xs:
            xs[name] += need_left
        width += need_left + need_right
        y = top
        box_h = 42 if any(m["stereo"] for m in self.meta.values()) else 30
        lifeline_top = y + box_h
        y += box_h + 30
        placed = []  # (y, item...)
        active = {}
        acts = []
        depth = 0
        stack = []
        for item in self.parts:
            kind = item[0]
            if kind == "msg":
                _, src, dst, text = item
                placed.append((y, item))
                if dst not in active:
                    active[dst] = y
                y += 36
            elif kind == "ret":
                _, src, dst, text = item
                placed.append((y, item))
                if src in active:
                    acts.append((src, active.pop(src), y))
                y += 36
            elif kind == "self":
                placed.append((y, item))
                y += 46
            elif kind == "note":
                _, target, lines, w = item
                if isinstance(target, tuple):
                    x0 = min(xs[target[0]], xs[target[1]])
                    nw = abs(xs[target[1]] - xs[target[0]]) if w is None else w
                else:
                    x0 = xs[target] + 12
                    nw = w or (max(rich_width(l, 11.5) for l in lines) + 22)
                h = len(lines) * 15 + 10
                placed.append((y, item, x0, nw, h))
                y += h + 10
            elif kind == "begin":
                placed.append((y, item, depth))
                stack.append((y, depth))
                y += 26
                depth += 1
            elif kind == "branch":
                placed.append((y, item, depth - 1))
                y += 42
            elif kind == "end":
                start_y, d = stack.pop()
                placed.append((y, item, start_y, d))
                y += 8
                depth -= 1
        bottom = y + 18
        for name, y0 in active.items():
            acts.append((name, y0, bottom - 10))

        # lifelines
        for name in self.order:
            c.line(xs[name], lifeline_top, xs[name], bottom, stroke="#94a3b8", sw=1, dash="4 4")
        # activation bars
        for name, y0, y1 in acts:
            c.rect(xs[name] - 4, y0 - 2, 8, y1 - y0 + 4, fill="#c7d2fe", stroke="#818cf8", sw=1,
                   container=False)
        # items
        for entry in placed:
            item = entry[1]
            kind = item[0]
            if kind in ("msg", "ret"):
                _, src, dst, text = item
                x1, x2 = xs[src], xs[dst]
                yy = entry[0] + 20
                c.polyline([(x1, yy), (x2, yy)], dash="7 5" if kind == "ret" else None,
                           marker_end="open" if kind == "ret" else "arrow",
                           stroke=MUTED if kind == "ret" else "#1e293b")
                c.rich((x1 + x2) / 2, yy - 6, text, self.LABEL, anchor="middle", check=False)
            elif kind == "self":
                _, src, text = item
                x1 = xs[src]
                yy = entry[0] + 16
                c.polyline([(x1, yy), (x1 + 34, yy), (x1 + 34, yy + 18), (x1 + 1, yy + 18)], marker_end="arrow")
                c.rich(x1 + 42, yy + 5, text, self.LABEL, check=False)
            elif kind == "note":
                _, target, lines, w = item
                c.note(entry[2], entry[0], lines, width=entry[3])
            elif kind == "begin":
                _, op, guard = item
                d = entry[2]
                x0 = xs[self.order[0]] - 14 + 10 * d
                x1 = xs[self.order[-1]] + 14 - 10 * d
                yy = entry[0]
                tab = text_width(op, 11.5, bold=True) + 16
                c.add('<path d="M%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f Z" '
                      'fill="#ffffff" stroke="%s" stroke-width="1"/>' % (
                          x0, yy, x0 + tab, yy, x0 + tab + 7, yy + 20, x1, yy + 20, x1, yy, x0, yy, LINE))
                c.text(x0 + 6, yy + 14, op, "h")
                if guard:
                    c.rich(x0 + tab + 14, yy + 14, guard, 11.5)
                c.add('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="none" stroke="%s" '
                      'stroke-width="1" stroke-dasharray="1 0"/>' % (x0, yy, x1 - x0, 0.1, LINE))
                stack_xy = getattr(self, "_open", {})
                stack_xy[d] = (x0, x1)
                self._open = stack_xy
            elif kind == "branch":
                _, label = item
                d = entry[2]
                x0, x1 = self._open[d]
                yy = entry[0] + 5
                c.line(x0, yy, x1, yy, stroke="#94a3b8", sw=1, dash="5 4")
                c.text(x0 + 10, yy + 17, label, "s")
            elif kind == "end":
                start_y, d = entry[2], entry[3]
                x0, x1 = self._open[d]
                c.add('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="none" stroke="%s" '
                      'stroke-width="1"/>' % (x0, start_y, x1 - x0, entry[0] - start_y, LINE))
        # participants (drawn last, on top of the lifelines)
        for name in self.order:
            m = self.meta[name]
            w = max(text_width(m["label"], 12.5, mono=True, bold=True),
                    text_width(m["stereo"], 11) if m["stereo"] else 0) + 24
            c.rect(xs[name] - w / 2, top, w, box_h, fill="#eef2ff", stroke="#4338ca", sw=1.2, rx=4)
            if m["stereo"]:
                c.text(xs[name], top + 14, m["stereo"], "s", "middle")
                c.text(xs[name], top + 30, m["label"], "h", "middle")
            else:
                c.text(xs[name], top + 20, m["label"], "h", "middle")
        self.width = math.ceil(width)
        self.height = math.ceil(bottom + 6)
        return c.render(self.width, self.height)


# ----------------------------------------------------------------------------------------
# Flow chart
# ----------------------------------------------------------------------------------------

class Flow:
    def __init__(self, uid, title=None):
        self.c = Canvas(uid, title)
        self.title = title
        self.nodes = {}
        self.edges = []
        self.fans = []

    def node(self, key, lines, x, y, shape="proc", fill="#ffffff", stroke=LINE, w=None, size=12.5,
             title=None, h=None):
        """x, y is the centre of the node."""
        lines = [lines] if isinstance(lines, str) else list(lines)
        all_lines = ([title] if title else []) + lines
        tw = max(rich_width(l, size) for l in all_lines)
        lh = 16
        if shape == "decision":
            nw = w or math.ceil(tw + 70)
            nh = h or len(lines) * lh + 44
        elif shape == "term":
            nw = w or math.ceil(tw + 44)
            nh = h or len(all_lines) * lh + 18
        elif shape == "plain":
            nw = w or math.ceil(tw + 8)
            nh = h or len(all_lines) * lh + 8
        else:
            nw = w or math.ceil(tw + 32)
            nh = h or len(all_lines) * lh + 20
        node = {"key": key, "x": x, "y": y, "w": nw, "h": nh, "shape": shape, "lines": lines,
                "title": title, "size": size}
        self.nodes[key] = node
        return node

    def anchor(self, key, side, t=0.5):
        n = self.nodes[key]
        if side == "top":
            return (n["x"] - n["w"] / 2 + n["w"] * t, n["y"] - n["h"] / 2)
        if side == "bottom":
            return (n["x"] - n["w"] / 2 + n["w"] * t, n["y"] + n["h"] / 2)
        if side == "left":
            return (n["x"] - n["w"] / 2, n["y"] - n["h"] / 2 + n["h"] * t)
        return (n["x"] + n["w"] / 2, n["y"] - n["h"] / 2 + n["h"] * t)

    def edge(self, a, b, label=None, a_side="bottom", b_side="top", dashed=False, arrow=True,
             tlabel=0.5, dx=0, dy=-5, ta=0.5, tb=0.5, mono=False):
        self.edges.append((a, b, label, a_side, b_side, dashed, arrow, tlabel, dx, dy, ta, tb, mono))

    def fan(self, src, targets, a_side="right", b_side="left", trunk=None):
        """Connect one node to several nodes with a single trunk and one branch per target.

        Several edges between the same pair of nodes would draw their vertical detours on top of
        each other; a fan draws that detour once. `trunk` is the x of the vertical part (default:
        between the source and the nearest target)."""
        self.fans.append((src, list(targets), a_side, b_side, trunk))

    def render(self, left=16, right=16, bottom=16):
        c = self.c
        for e in self.edges:
            a, b, label, a_side, b_side, dashed, arrow, tlabel, dx, dy, ta, tb, mono = e
            na, nb = self.nodes[a], self.nodes[b]
            p1 = self.anchor(a, a_side, ta)
            p2 = self.anchor(b, b_side, tb)

            class _B:
                pass

            sa = _B()
            sa.x, sa.y, sa.right, sa.bottom = (na["x"] - na["w"] / 2, na["y"] - na["h"] / 2,
                                                na["x"] + na["w"] / 2, na["y"] + na["h"] / 2)
            sb = _B()
            sb.x, sb.y, sb.right, sb.bottom = (nb["x"] - nb["w"] / 2, nb["y"] - nb["h"] / 2,
                                                nb["x"] + nb["w"] / 2, nb["y"] + nb["h"] / 2)
            if a == b:
                continue
            pts = route(p1, a_side, p2, b_side, sa, sb)
            owner = c.new_owner()
            c.polyline(pts, dash="6 4" if dashed else None, marker_end="arrow" if arrow else None, owner=owner)
            if label:
                px, py = point_along(pts, tlabel)
                c.defer_label(px + dx, py + dy, label, mono=mono, owner=owner)
        for src, targets, a_side, b_side, trunk in self.fans:
            owner = c.new_owner()
            c.edge_names[owner] = "%s -> %s" % (src, ", ".join(targets))
            sx, sy = self.anchor(src, a_side)
            ends = [self.anchor(t, b_side) for t in targets]
            mx = trunk if trunk is not None else (sx + min(x for x, _ in ends)) / 2
            ys = [y for _, y in ends] + [sy]
            c.polyline([(sx, sy), (mx, sy)], owner=owner)
            c.line(mx, min(ys), mx, max(ys), owner=owner)
            for (tx, ty) in ends:
                c.polyline([(mx, ty), (tx, ty)], marker_end="arrow", owner=owner)
        for n in self.nodes.values():
            x, y, w, h = n["x"] - n["w"] / 2, n["y"] - n["h"] / 2, n["w"], n["h"]
            size = n["size"]
            stroke = LINE
            fill = "#ffffff"
            if n["shape"] == "decision":
                c.add('<path d="M%.1f,%.1f L%.1f,%.1f L%.1f,%.1f L%.1f,%.1f Z" fill="%s" stroke="%s" '
                      'stroke-width="1.2"/>' % (n["x"], y, x + w, n["y"], n["x"], y + h, x, n["y"], fill, stroke))
                c.rects.append((x + w * 0.2, y, w * 0.6, h))
            elif n["shape"] == "term":
                c.rect(x, y, w, h, fill=fill, stroke=stroke, rx=h / 2)
            elif n["shape"] == "plain":
                c.rects.append((x, y, w, h))
            else:
                c.rect(x, y, w, h, fill=fill, stroke=stroke, rx=5)
            n_lines = n["lines"]
            total = (1 if n["title"] else 0) + len(n_lines)
            cy = y + (h - total * 16) / 2 + 12.5
            if n["title"]:
                c.rich(n["x"], cy, n["title"], size, anchor="middle", bold=True)
                cy += 16
            for l in n_lines:
                c.rich(n["x"], cy, l, size, anchor="middle")
                cy += 16
        c.flush_labels()
        xs = [n["x"] + n["w"] / 2 for n in self.nodes.values()] + [r[0] + r[2] for r in c.rects]
        ys = [n["y"] + n["h"] / 2 for n in self.nodes.values()] + [r[1] + r[3] for r in c.rects]
        self.width = math.ceil(max(xs) + right)
        self.height = math.ceil(max(ys) + bottom)
        return c.render(self.width, self.height)


# ----------------------------------------------------------------------------------------
# class diagrams: edges first, boxes on top, then geometry checks
# ----------------------------------------------------------------------------------------

def seg_hits_rect(p, q, rect):
    """Does the segment p-q intersect the rectangle (Liang-Barsky)?"""
    (x1, y1), (x2, y2) = p, q
    rx, ry, rw, rh = rect

    def inside(x, y):
        return rx < x < rx + rw and ry < y < ry + rh

    if inside(x1, y1) or inside(x2, y2):
        return True
    dx, dy = x2 - x1, y2 - y1
    t0, t1 = 0.0, 1.0
    for pp, qq in ((-dx, x1 - rx), (dx, rx + rw - x1), (-dy, y1 - ry), (dy, ry + rh - y1)):
        if pp == 0:
            if qq < 0:
                return False
            continue
        t = qq / pp
        if pp < 0:
            t0 = max(t0, t)
        else:
            t1 = min(t1, t)
        if t0 > t1:
            return False
    return True


class ClassDiagram:
    """Collects UML classes and edges, checks the geometry and renders when render() is called.

    Edges are routed in render(), after the gaps between adjacent columns have been widened far
    enough for the labels of the horizontal edges between them. Labels are drawn last, so no box
    and no other line can cover them; render() reports whatever still overlaps."""

    def __init__(self, uid, title=None):
        self.c = Canvas(uid, title)
        self.classes = []
        self.edge_specs = []
        self.tree_specs = []
        self.polylines = []

    def add(self, cls, x, y):
        cls.place(x, y)
        self.classes.append(cls)
        return cls

    def edge(self, src, dst, **kw):
        self.edge_specs.append((src, dst, kw))

    def tree(self, parent, children, bus_y, ta=0.5, tc=None):
        self.tree_specs.append((parent, children, bus_y, ta, tc))

    def _widen_gaps(self, width):
        """Move columns apart until every label of a horizontal edge fits between its boxes."""
        need = {}
        for src, dst, kw in self.edge_specs:
            label = kw.get("label")
            if not label or src.col is None or dst.col is None or abs(src.col - dst.col) != 1:
                continue
            left, right = (src, dst) if dst.col > src.col else (dst, src)
            span = right.x - left.right
            w = text_width(label, 11.5, mono=False) + 28
            if w > span:
                need[right.col] = max(need.get(right.col, 0), w - span)
        shift = 0
        for col in sorted(need):
            shift += need[col]
            for cls in self.classes:
                if cls.col is not None and cls.col >= col:
                    cls.x += need[col]
        return width + shift

    def _route(self):
        for src, dst, kw in self.edge_specs:
            pts = uml_edge(self.c, src, dst, **kw)
            self.polylines.append((pts, src, dst))
        for parent, children, bus_y, ta, tc in self.tree_specs:
            tree_lines(self.c, parent, children, bus_y, ta, tc)
            px, py = parent.anchor("bottom", ta)
            self.polylines.append(([(px, bus_y), (px, py)], parent, children[0]))

    def render(self, width, height):
        width = self._widen_gaps(width)
        self._route()
        for a, b in overlap(self.classes, [k.name for k in self.classes]):
            self.c.warnings.append("classes overlap: %s / %s" % (a, b))
        for pts, src, dst in self.polylines:
            for k in self.classes:
                if k is src or k is dst:
                    continue
                rect = (k.x, k.y, k.w, k.h)
                if any(seg_hits_rect(p, q, rect) for p, q in zip(pts, pts[1:])):
                    self.c.warnings.append("edge %s -> %s crosses %s" % (src.name, dst.name, k.name))
            for p in pts:
                if p[0] < 0 or p[1] < 0 or p[0] > width or p[1] > height:
                    self.c.warnings.append("edge %s -> %s leaves the canvas" % (src.name, dst.name))
        for k in self.classes:
            if k.x < 0 or k.y < 0 or k.right > width or k.bottom > height:
                self.c.warnings.append("class leaves the canvas: %s" % k.name)
        for cls in self.classes:
            cls.draw(self.c)
        self.c.flush_labels()
        return self.c.render(width, height)


# the column index of a class is set by grid(); it is None for hand-placed classes
UmlClass.col = None


def tree(d, parent, children, bus_y, ta=0.5, tc=None):
    d.tree(parent, children, bus_y, ta=ta, tc=tc)


def tree_lines(c, parent, children, bus_y, ta=0.5, tc=None):
    """Generalization bus: every child's top meets one horizontal line, a single hollow triangle
    points from that line to the parent."""
    owner = c.new_owner()
    c.edge_names[owner] = "tree of %s" % parent.name
    px, py = parent.anchor("bottom", ta)
    xs = []
    for i, ch in enumerate(children):
        x, y = ch.anchor("top", (tc[i] if tc else 0.5))
        xs.append(x)
        c.line(x, bus_y, x, y, stroke=LINE, sw=1.3, owner=owner)
    c.line(min(xs + [px]), bus_y, max(xs + [px]), bus_y, stroke=LINE, sw=1.3, owner=owner)
    c.polyline([(px, bus_y), (px, py)], marker_end="tri", owner=owner)


def grid(d, cols, left=20, gap=44):
    """Place classes column by column; a column is a list of (UmlClass, y). Returns the canvas width."""
    x = left
    for index, col in enumerate(cols):
        width = 0
        for cls, y in col:
            cls.col = index
            d.add(cls, x, y)
            width = max(width, cls.w)
        x += width + gap
    return x - gap + left


def row(d, specs, x0, y, gap):
    """Place classes left to right on one row; returns the placed classes."""
    out = []
    x = x0
    for cls in specs:
        out.append(d.add(cls, x, y))
        x = cls.right + gap
    return out


def frame(d, boxes, title, pad=14, extra_bottom=0):
    """A light frame with a name tab around a group of classes."""
    x0 = min(b.x for b in boxes) - pad
    y0 = min(b.y for b in boxes) - pad - 16
    x1 = max(b.right for b in boxes) + pad
    y1 = max(b.bottom for b in boxes) + pad + extra_bottom
    package(d.c, x0, y0, x1 - x0, y1 - y0, title)
    return (x0, y0, x1, y1)
