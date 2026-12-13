#!/usr/bin/env bash
# Exports every diagrams/*.drawio to diagrams/*.svg (inlined into the pages by tools/build.py)
# and to diagrams/preview/*.png (for a visual check). Needs the draw.io desktop CLI; on Linux
# without a display it also needs Xvfb. Re-run after editing a .drawio file, then run tools/build.py.
set -euo pipefail
cd "$(dirname "$0")/.."
for src in diagrams/*.drawio; do
  name="${src%.drawio}"
  xvfb-run -a drawio -x -f svg --svg-theme light -o "$name.svg" "$src" --no-sandbox --disable-gpu --disable-dev-shm-usage >/dev/null 2>&1
  xvfb-run -a drawio -x -f png -o "$name.png" "$src" --no-sandbox --disable-gpu --disable-dev-shm-usage >/dev/null 2>&1
  mv "$name.png" "diagrams/preview/$(basename "$name").png"
  echo "exported $(basename "$name")"
done
