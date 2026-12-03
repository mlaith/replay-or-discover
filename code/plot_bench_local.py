import pandas as pd, matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
B, O, A = "#2a78d6", "#eb6834", "#1baf7a"; INK, MUTED, GRID = "#1f1f1e", "#6b6a63", "#e6e5e0"
plt.rcParams.update({"font.size": 8, "axes.edgecolor": MUTED, "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": GRID,
    "grid.linewidth": .6, "axes.axisbelow": True, "figure.dpi": 200})
d = pd.read_csv("results/bench_local_v2.csv")
d["series"] = d.tag.str.rsplit("_", n=1).str[0]; d["pct"] = d.tag.str.rsplit("_", n=1).str[1].astype(float)
m = d.groupby(["series", "pct"]).seconds.median().reset_index()
fig, ax = plt.subplots(figsize=(3.4, 1.9))
for s, c, lab in [("spark_t1", O, "Spark, 1 thread"), ("spark_t2", B, "Spark, 2 threads"), ("duck_t1", A, "DuckDB, 1 thread")]:
    x = m[m.series == s].sort_values("pct")
    ax.plot(x.pct, x.seconds, color=c, lw=1.6, marker="o", ms=4)
    ax.annotate(lab, (x.pct.iloc[-1], x.seconds.iloc[-1]), xytext=(4, 0), textcoords="offset points", va="center", fontsize=7, color=INK)
ax.set_xticks([2.5, 5, 10], ["2.5%\n8.8M", "5%\n17.5M", "10%\n35.8M"]); ax.set_xlim(1.5, 15.8); ax.set_ylim(0, None)
ax.set_ylabel("Runtime (s)"); ax.set_xlabel("Share of users (events)")
fig.tight_layout(); fig.savefig("figs/bench_local.pdf"); fig.savefig("figs/bench_local.png")
