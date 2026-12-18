"""Figures for the final report from results/final/*.csv.  usage: python code/plot_final.py [results/final] [report/figs]"""
import sys, pandas as pd, matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
src = sys.argv[1] if len(sys.argv) > 1 else "results/final"; out = sys.argv[2] if len(sys.argv) > 2 else "report/figs"
B, O, A, P = "#2a78d6", "#eb6834", "#1baf7a", "#8a5cd1"; INK, MUTED, GRID = "#1f1f1e", "#6b6a63", "#e6e5e0"
plt.rcParams.update({"font.size": 8, "axes.edgecolor": MUTED, "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": GRID,
    "grid.linewidth": .6, "axes.axisbelow": True, "figure.dpi": 200})

# Fig: laptop speed-up vs threads
g = pd.read_csv(f"{src}/laptop_spark_grid.csv")
fig, ax = plt.subplots(figsize=(3.4, 2.1))
ax.plot([1, 16], [1, 16], color=MUTED, lw=.8, ls="--"); ax.annotate("ideal", (9, 9), xytext=(-2, 4), textcoords="offset points", fontsize=7, color=MUTED, rotation=33)
for pct, c, dy in [(25, A, -7), (50, B, 0), (100, O, 7)]:
    x = g[g.pct == pct].sort_values("threads")
    ax.plot(x.threads, x.speedup_vs_1thread, color=c, lw=1.6, marker="o", ms=3.5)
    ax.annotate(f"{pct}% of users", (16, x.speedup_vs_1thread.iloc[-1]), xytext=(5, dy), textcoords="offset points", va="center", fontsize=7, color=INK)
ax.set_xticks([1, 2, 4, 8, 16]); ax.set_xlim(0, 22.5); ax.set_ylim(0, 16.5)
ax.set_xlabel("Spark threads (laptop, local mode)"); ax.set_ylabel("Speed-up vs. 1 thread")
fig.tight_layout(); fig.savefig(f"{out}/bench_laptop.pdf"); fig.savefig(f"{out}/bench_laptop.png")

# Fig: cluster runtime vs input size
c = pd.read_csv(f"{src}/cluster_spark_scaling.csv")
lab = {"SN2": "1 node, 2 cores", "SN4": "1 node, 4 cores", "C2x2": "2 workers, 4 cores", "C3x2": "3 workers, 6 cores"}
col = {"SN2": O, "SN4": P, "C2x2": B, "C3x2": A}
fig, ax = plt.subplots(figsize=(3.4, 2.1))
for k in ["SN2", "SN4", "C2x2", "C3x2"]:
    x = c[c.cluster == k].sort_values("pct")
    ax.plot(x.pct, x.median_s / 60, color=col[k], lw=1.6, marker="o", ms=3.5)
    ax.fill_between(x.pct, x.min_s / 60, x.max_s / 60, color=col[k], alpha=.15, lw=0)
    ax.annotate(lab[k], (100, x.median_s.iloc[-1] / 60), xytext=(4, 0), textcoords="offset points", va="center", fontsize=7, color=INK)
ax.set_xticks([25, 50, 100], ["25%\n86M", "50%\n176M", "100%\n351M"]); ax.set_xlim(18, 150); ax.set_ylim(0, None)
ax.set_xlabel("Share of users (events)"); ax.set_ylabel("Runtime (min)")
fig.tight_layout(); fig.savefig(f"{out}/bench_cluster.pdf"); fig.savefig(f"{out}/bench_cluster.png")
