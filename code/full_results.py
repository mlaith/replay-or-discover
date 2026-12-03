"""Summarise a Spark analytics run, check it against DuckDB, and draw the report's monthly figure.

usage: python code/full_results.py --spark results/full/analytics/spark_full --duck results/full/analytics/duck_full
       --out results/full [--fig figs/monthly_discovery]
Writes <out>/summary.json (headline numbers) and <out>/parity.txt (Spark vs DuckDB, table by table).
"""
import argparse, glob, json, os
import numpy as np, pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("--spark", required=True)
ap.add_argument("--duck", default=None)
ap.add_argument("--out", required=True)
ap.add_argument("--fig", default=None)
a = ap.parse_args()


def sp(name):  # Spark writes a folder with one part-*.csv
    f = glob.glob(f"{a.spark}/{name}/part-*.csv") or glob.glob(f"{a.spark}/{name}.csv")
    return pd.read_csv(f[0], keep_default_na=False, na_values=[""])  # "NA" = Namibia


S = {k: sp(k) for k in ["monthly", "replay", "groups", "delay", "active", "artist", "warmup", "gaps",
                        "per_user", "group_quantiles"]}
pu = S["per_user"]
pu_c = pu.dropna(subset=["country"])
S["country"] = (pu_c.groupby("country").agg(users=("user_id", "count"), plays=("plays", "sum"),
                discoveries=("discoveries", "sum"), eligible=("eligible", "sum"), replayed7=("replayed7", "sum"))
                .reset_index())

# ---------------- headline numbers ----------------
m, r, g = S["monthly"], S["replay"].iloc[0], S["groups"].set_index("group")
d = S["delay"].set_index("bucket")["count"]; act = S["active"].set_index("active7")
art = S["artist"].set_index("new_artist"); w = S["warmup"].iloc[0]; gp = S["gaps"]
pct = lambda x, y: round(100 * x / y, 2)
cty = S["country"][S["country"].users >= 50].assign(rate=lambda x: 100 * x.discoveries / x.plays).sort_values("rate")
mm = m[(m.users >= 100)].copy()
mm = mm.iloc[:-1] if len(mm) else mm  # drop the partial final month
mm["rate"] = 100 * mm.discoveries / mm.plays
summ = dict(
    users=int(len(pu)), events=int(pu.u_events.sum()), warm_plays=int(m.plays.sum()),
    discoveries=int(m.discoveries.sum()), discovery_rate=pct(m.discoveries.sum(), m.plays.sum()),
    months=int(len(m)), monthly_rate_2007_2014=[round(mm[mm.month >= "2007"].rate.min(), 1),
                                                round(mm[mm.month >= "2007"].rate.max(), 1)],
    eligible=int(r.eligible), replayed7=int(r.replayed7), replay7_rate=pct(r.replayed7, r.eligible),
    replay7_excl30m_rate=pct(r.replayed7_30m, r.eligible), never_replayed=pct(d.get("never", 0), d.sum()),
    delay_pct={k: pct(v, d.sum()) for k, v in d.items()},
    groups={q: dict(discovery=pct(g.loc[q, "discoveries"], g.loc[q, "plays"]),
                    replay7=pct(g.loc[q, "replayed7"], g.loc[q, "eligible"]), users=int(g.loc[q, "users"]))
            for q in g.index},
    group_quantiles=S["group_quantiles"].u_events.tolist(),
    new_artist_share=pct(art.loc[1, "discoveries"], art.discoveries.sum()),
    replay_new_artist=pct(art.loc[1, "replayed7"], art.loc[1, "eligible"]),
    replay_known_artist=pct(art.loc[0, "replayed7"], art.loc[0, "eligible"]),
    warmup={W: dict(discovery=pct(w[f"disc_w{W}"], w[f"plays_w{W}"]), replay7=pct(w[f"rep_w{W}"], w[f"elig_w{W}"]))
            for W in (0, 30, 90, 180)},
    users_gap_gt30=pct((gp.max_gap_days > 30).sum(), len(gp)), users_gap_gt90=pct((gp.max_gap_days > 90).sum(), len(gp)),
    inactive_next_week_share=pct(act.loc[0, "eligible"], act.eligible.sum()),
    replay_inactive=pct(act.loc[0, "replayed7"], act.loc[0, "eligible"]),
    replay_active=pct(act.loc[1, "replayed7"], act.loc[1, "eligible"]),
    countries_total=int(S["country"].shape[0]), countries_ge50=int(len(cty)),
    country_low=[(c, round(v, 1), int(u)) for c, v, u in cty[["country", "rate", "users"]].head(3).values],
    country_high=[(c, round(v, 1), int(u)) for c, v, u in cty[["country", "rate", "users"]].tail(3).values],
)
os.makedirs(a.out, exist_ok=True)
json.dump(summ, open(f"{a.out}/summary.json", "w"), indent=1, default=str)
print(json.dumps(summ, indent=1, default=str))

# ---------------- Spark vs DuckDB ----------------
if a.duck:
    D = {os.path.basename(f)[:-4]: pd.read_csv(f, keep_default_na=False, na_values=[""]) for f in glob.glob(f"{a.duck}/*.csv")}
    keys = dict(monthly=["month"], replay=[], delay=["bucket"], active=["active7"], artist=["new_artist"],
                country=["country"])
    lines, ok_all = [], True
    for k, key in keys.items():
        s, dd = S[k].copy(), D[k].copy()
        cols = [c for c in s.columns if c in dd.columns]
        if key:
            s, dd = s[cols].sort_values(key).reset_index(drop=True), dd[cols].sort_values(key).reset_index(drop=True)
        else:
            s, dd = s[cols], dd[cols]
        num = [c for c in cols if c not in key]
        same = len(s) == len(dd) and (not key or (s[key].astype(str).values == dd[key].astype(str).values).all()) \
            and np.array_equal(s[num].to_numpy(dtype="int64"), dd[num].to_numpy(dtype="int64"))
        ok_all &= bool(same)
        lines.append(f"{k:8s} rows spark={len(s):4d} duckdb={len(dd):4d}  identical={same}")
    lines.append(f"ALL IDENTICAL: {ok_all}")
    open(f"{a.out}/parity.txt", "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))

# ---------------- figure ----------------
if a.fig:
    import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
    B, INK, MUTED, GRID = "#2a78d6", "#1f1f1e", "#6b6a63", "#e6e5e0"
    plt.rcParams.update({"font.size": 8, "axes.edgecolor": MUTED, "axes.labelcolor": INK, "xtick.color": MUTED,
        "ytick.color": MUTED, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
        "grid.color": GRID, "grid.linewidth": .6, "axes.axisbelow": True, "figure.dpi": 200})
    import matplotlib.dates as mdates
    x = mm[mm.month >= "2007"].assign(month=lambda t: pd.to_datetime(t.month))
    fig, ax = plt.subplots(figsize=(3.4, 1.8))
    ax.plot(x.month, x.rate, color=B, lw=1.5)
    ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    ax.set_ylabel("Discovery share of plays (%)"); ax.set_ylim(0, None)
    fig.tight_layout(); fig.savefig(a.fig + ".pdf"); fig.savefig(a.fig + ".png")
