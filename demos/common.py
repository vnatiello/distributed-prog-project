# demos/common.py
#
# Chart style and the version runner shared by the demos

NUM_WORKERS = 4
GRAY = "#9c9c9c"
INK = "#191919"

CHART_STYLE = {
    "axes.axisbelow": True,
    "axes.edgecolor": "#c2c2c2",
    "axes.labelcolor": "#666666",
    "axes.spines.right": False,
    "axes.spines.top": False,
    "axes.titlecolor": INK,
    "grid.color": "#e7e7e7",
    "grid.linewidth": 1,
    "xtick.color": "#666666",
    "ytick.color": "#666666",
}


def run_versions(versions, *inputs):
    return {name: run(*inputs, NUM_WORKERS) for name, run in versions.items()}
