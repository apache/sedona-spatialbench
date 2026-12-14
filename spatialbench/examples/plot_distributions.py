# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# /// script
# requires-python = ">=3.9"
# dependencies = ["matplotlib"]
# ///
"""Draw docs/image/distribution-*.png from the distribution_points example.

Run from anywhere in the repository:

    uv run spatialbench/examples/plot_distributions.py

Then shrink the images with
`pre-commit run oxipng --files docs/image/distribution-*.png`.
"""

import csv
import subprocess
from collections import Counter, defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

REPO = Path(__file__).resolve().parents[2]


def main():
    out = subprocess.run(
        ["cargo", "run", "--quiet", "--release", "-p", "spatialbench"]
        + ["--example", "distribution_points"],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
    ).stdout

    points = defaultdict(lambda: ([], []))
    for row in csv.DictReader(out.splitlines()):
        xs, ys = points[row["distribution"]]
        xs.append(float(row["x"]))
        ys.append(float(row["y"]))

    for name, (xs, ys) in points.items():
        # 800 px square, shown at 400 px on the page.
        fig, ax = plt.subplots(figsize=(4, 4), dpi=200)
        ax.scatter(xs, ys, s=2, linewidths=0, color="#1f4e79", alpha=0.6)
        ax.set_xlim(0, 1)
        ax.set_ylim(0, 1)
        ax.set_aspect("equal")
        ax.set_xticks([0, 0.5, 1])
        ax.set_yticks([0, 0.5, 1])
        if name == "hierarchical-thomas":
            # A city is only a few pixels wide, so zoom in on the densest one.
            cells = Counter((int(x * 50), int(y * 50)) for x, y in zip(xs, ys))
            (i, j), _ = cells.most_common(1)[0]
            cx, cy = (i + 0.5) / 50, (j + 0.5) / 50
            inset = ax.inset_axes([0.58, 0.04, 0.38, 0.38])
            inset.scatter(xs, ys, s=3, linewidths=0, color="#1f4e79", alpha=0.6)
            inset.set_xlim(cx - 0.02, cx + 0.02)
            inset.set_ylim(cy - 0.02, cy + 0.02)
            inset.set_xticks([])
            inset.set_yticks([])
            ax.indicate_inset_zoom(inset, edgecolor="black")
        fig.tight_layout()
        fig.savefig(REPO / "docs" / "image" / f"distribution-{name}.png")
        plt.close(fig)


if __name__ == "__main__":
    main()
