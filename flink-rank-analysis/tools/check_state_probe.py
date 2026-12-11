#!/usr/bin/env python3
"""Checks the state columns of the walkthrough against the ORIGINAL Flink classes.

verify/StateProbe.java feeds the same inputs to the real functions of flink-table-runtime
(with an in-memory fake of the keyed state) and records the partition state after every row
(demo-out/state-probe.json). This script compares that recording with the state recorded by
tools/simulate.py (demo-out/walkthrough.json).
"""

import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def flatten(row):
    """A JoinedRowData is printed as [header, footer]; flatten it into one field list."""
    out = []
    for f in row:
        if isinstance(f, list) and f and isinstance(f[0], list):
            out.extend(flatten(f))
        else:
            out.append(f)
    return out


def messages(raw):
    kinds = {"+I": "+I", "-U": "-U", "+U": "+U", "-D": "-D"}
    out = []
    for i in range(0, len(raw) - 1, 2):
        assert raw[i] in kinds, raw[i]
        out.append([raw[i], flatten(raw[i + 1])])
    return out


def key_of(k):
    return k[0] if isinstance(k, list) else k


def canon(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def norm_buffer(entries):
    return [[key_of(e[0]), e[1]] for e in entries]


def norm_entries(entries, mode):
    """MapState entries as a sorted list, independent of the iteration order of the fake state."""
    out = []
    for e in entries:
        if mode == "updatable":
            row, inner = e[0], e[1]
            out.append(canon([row, inner]))
        else:
            out.append(canon([key_of(e[0]), e[1]]))
    return sorted(out)


def state_of(listing, key):
    for item in listing:
        if item[0] == key:
            return item[1]
    return {}


def main():
    probe = json.load(open(os.path.join(ROOT, "demo-out", "state-probe.json"), encoding="utf-8"))
    walk = json.load(open(os.path.join(ROOT, "demo-out", "walkthrough.json"), encoding="utf-8"))
    failures = 0
    for case, steps in probe.items():
        simulated = walk[case]["steps"]
        assert len(steps) == len(simulated), (case, len(steps), len(simulated))
        mode = "updatable" if walk[case]["function"] == "UpdatableTopNFunction" else "other"
        for i, (real, sim) in enumerate(zip(steps, simulated)):
            key = sim["in"][1][0]
            rs = state_of(real["state"], key)
            ss = state_of([[s["key"], s] for s in sim["state"]], key)
            checks = {
                "input": [real["in"][0], flatten(real["in"][1])] == sim["in"],
                "output": messages(real["out"]) == sim["out"],
                "buffer": norm_buffer(rs.get("buffer", [])) == [[e[0], list(e[1])] for e in ss.get("buffer", [])],
                "dataState": norm_entries(rs.get("dataState", []), mode) == norm_entries(ss.get("dataState", []), mode),
            }
            if "sortedMap" in rs:
                checks["sortedMap"] = [[key_of(e[0]), e[1]] for e in rs["sortedMap"]] == ss["sortedMap"]
            bad = [k for k, ok in checks.items() if not ok]
            if bad:
                failures += 1
                print("FAIL %s step %d: %s" % (case, i + 1, ", ".join(bad)))
                for k in bad:
                    print("   real:     %s" % json.dumps(rs.get(k), ensure_ascii=False))
                    print("   simulated: %s" % json.dumps(ss.get(k), ensure_ascii=False))
            else:
                print("ok   %s step %d: input, output, buffer and state match (%s)" % (
                    case, i + 1, "real " + walk[case]["function"]))
    print("FAILURES: %d" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
