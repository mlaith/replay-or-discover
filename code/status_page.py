"""Builds results/status/index.html: a live-ish status page of every run (laptop grid + Dataproc).
Run from the project root with Windows Python:  python code/status_page.py
Reads results/bench_laptop/grid.log, results/status/state.json and asks gcloud for clusters/jobs."""
import json, re, subprocess, html, datetime as dt, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
LOG = ROOT / "results/bench_laptop/grid.log"
ST = json.loads((ROOT / "results/status/state.json").read_text(encoding="utf-8"))
PROJ, REG = "yzv411e-bda-2026", "europe-west1"
e = lambda s: html.escape(str(s))

# ---------- laptop grid ----------
THREADS = [1, 2, 4, 8, 16]
plan = [(p, r, t) for p in (25, 50, 100) for r in (1, 2, 3) for t in THREADS]
starts, dones, notes = {}, {}, []
for line in LOG.read_text(encoding="utf-8", errors="replace").splitlines() if LOG.exists() else []:
    m = re.match(r"(\S+) (start|done)\s+spark_t(\d+)_(\d+) r(\d)", line)
    if m:
        ts = dt.datetime.fromisoformat(m[1]); key = (int(m[4]), int(m[5]), int(m[3]))
        (starts if m[2] == "start" else dones)[key] = ts
    elif "PAUSE" in line or "SKIP" in line or "ingest" in line or "naive" in line or "FINISHED" in line:
        notes.append(line)
dur = {k: (dones[k] - starts[k]).total_seconds() / 60 for k in dones if k in starts and dones[k] >= starts[k]}
base = {}  # minutes per 25% run by threads, for estimates
for t in THREADS:
    v = [dur[(25, r, t)] for r in (1, 2, 3) if (25, r, t) in dur]
    base[t] = sorted(v)[len(v) // 2] if v else {1: 16, 2: 9, 4: 5.5, 8: 3.6, 16: 3}[t]
est = lambda p, t: base[t] * p / 25 * (1.1 if p == 100 else 1.0)
now = dt.datetime.now().astimezone()
rows, done_n, running, remain = [], 0, None, 0.0
for k in plan:
    p, r, t = k
    if k in dur:
        st, d = "done", f"{dur[k]:.1f} min"; done_n += 1
    elif k in starts and (k not in dones or dones[k] < starts[k]):
        el = (now - starts[k]).total_seconds() / 60
        st, d = "running", f"{el:.0f} min so far (expect ~{est(p, t):.0f})"; running = k
        remain += max(est(p, t) - el, 1)
    else:
        st, d = "waiting", f"~{est(p, t):.0f} min (estimate)"; remain += est(p, t)
    rows.append((p, r, t, st, d))
remain += 60  # ingestion test at the end
pct_done = done_n / len(plan) * 100

# ---------- cloud ----------
def g(args):
    try:
        out = subprocess.run(["gcloud", *args, f"--project={PROJ}", f"--region={REG}"], capture_output=True,
                             text=True, timeout=90, shell=True)
        return out.stdout.strip()
    except Exception as ex:
        return f"(gcloud error: {ex})"
clusters = [l.split("\t") for l in g(["dataproc", "clusters", "list", "--format=value(clusterName,status.state)"]).splitlines() if l]
jobs = [l.split("\t") for l in g(["dataproc", "jobs", "list", "--limit=12",
        "--format=value(reference.jobId,status.state,placement.clusterName,status.stateStartTime)"]).splitlines() if l]

# ---------- page ----------
badge = lambda s: f'<span class="b {e(s.split()[0])}">{e(s)}</span>'
lap_rows = "".join(f"<tr><td>{p}%</td><td>{t}</td><td>{r}</td><td>{badge(s)}</td><td>{e(d)}</td></tr>" for p, r, t, s, d in rows)
cloud_rows = "".join(
    f"<tr><td><b>{e(w['id'])}</b></td><td>{badge(w['state'])}</td><td>{e(w['cluster'])}</td><td>{e(w['est'])}</td>"
    f"<td>{e(w['what'])}<br><i>Why:</i> {e(w['why'])}</td></tr>" for w in ST["cloud"])
cl = "".join(f"<li><code>{e(c[0])}</code> {badge(c[1] if len(c) > 1 else '?')}</li>" for c in clusters) or "<li>No cluster running right now (nothing is being charged).</li>"
jb = "".join(f"<tr><td><code>{e(j[0][:40])}</code></td><td>{badge(j[1] if len(j)>1 else '?')}</td><td>{e(j[2] if len(j)>2 else '')}</td><td>{e(j[3][:16].replace('T',' ') if len(j)>3 else '')} UTC</td></tr>" for j in jobs) or "<tr><td colspan=4>No cloud jobs yet.</td></tr>"
ev = "".join(f"<li><b>{e(a)}</b> {e(b)}</li>" for a, b in reversed(ST["events"]))
extra = "".join(f"<li><code>{e(n)}</code></li>" for n in notes[-6:])
fin = now + dt.timedelta(minutes=remain)
pause = now.replace(hour=16, minute=20, second=0, microsecond=0)

eta = fin.strftime("%a %H:%M")
if any("FINISHED" in n for n in notes): eta = "done (all runs + ingestion test finished)"
if running:
    p, r, t = running
    lap_now = (f"<code>spark-submit --master local[{t}] cloud/spark_job.py --mode core --frac {p}% (repeat {r})</code>"
               f"<p>Spark on this laptop, using <b>{t}</b> CPU thread{'s' if t > 1 else ''}, computing discovery / repetition / 7-day replay for "
               f"<b>{p}%</b> of the users. Repeat {r} of 3. We time it to see how much faster more threads make it.</p>")
else:
    lap_now = "<p>No laptop run active right now (paused, finished, or between runs).</p>"
cloud_live = next((w for w in ST["cloud"] if w["state"].startswith(("running", "starting"))), None)
cloud_now = (f"<code>gcloud dataproc workflow-templates instantiate-from-file --file={e(cloud_live['file'])}</code>"
             f"<p><b>{e(cloud_live['id'])}</b> on {e(cloud_live['cluster'])}: {e(cloud_live['what'])}</p>") if cloud_live else "<p>No cloud workflow active.</p>"

page = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Run status: Replay or Discover?</title>
<meta name="claude:search" content="A status board for a big-data term project's benchmark runs. It shows the progress of Spark runs on a laptop and of Google Cloud Dataproc cluster workflows, what command is running now, what each run means, and a log of events. Black and white with a mint field, like a build monitor.">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@500;700&family=Inter:wght@400;600&display=swap">
<style>
:root{{color-scheme:light dark;--bg:light-dark(#fff,#0b0b10);--ink:light-dark(#0b0b10,#f3f3f3);--mint:light-dark(#b8f5d0,#123d27);--mute:light-dark(#555,#aaa);--line:light-dark(#e3e3e3,#2a2a30)}}
:root[data-theme=light]{{color-scheme:light}}:root[data-theme=dark]{{color-scheme:dark}}
*{{box-sizing:border-box;min-width:0}}
body{{margin:0;background:var(--bg);color:var(--ink);font:16px/1.55 Inter,system-ui,sans-serif;overflow-x:clip}}
h1,h2,.big{{font-family:"Space Grotesk",sans-serif;line-height:1.05;margin:0}}
h1{{font-size:clamp(30px,5vw,48px)}}h2{{font-size:26px;margin:40px 0 12px}}
.wrap{{max-width:1240px;margin:auto;padding:0 20px}}
.hero{{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,340px),1fr))}}
.hero>div{{padding:32px 20px}}.f{{background:var(--mint)}}
.big{{font-size:clamp(48px,9vw,96px);font-weight:700}}
.bar{{height:14px;background:var(--line);margin:14px 0}}.bar i{{display:block;height:100%;background:var(--ink)}}
.mute{{color:var(--mute);font-size:14px}}
code{{overflow-wrap:anywhere;font-size:14px;background:var(--line);padding:2px 5px}}
.now{{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,420px),1fr));gap:20px}}
.now>div{{border-top:3px solid var(--ink);padding-top:10px}}
table{{border-collapse:collapse;width:100%;font-size:15px}}td,th{{text-align:left;padding:7px 8px;border-bottom:1px solid var(--line);vertical-align:top}}
.b{{font-size:13px;padding:2px 8px;white-space:nowrap;border:1px solid var(--ink)}}
.b.done,.b.DONE{{background:var(--ink);color:var(--bg)}}.b.running,.b.RUNNING,.b.starting,.b.CREATING{{background:var(--mint)}}
.b.ERROR,.b.failed{{background:#ffb3b3;color:#000}}
.scroll{{overflow-x:auto;max-height:520px}}ul{{padding-left:20px}}li{{margin:4px 0}}
dl{{display:grid;grid-template-columns:minmax(0,12em) minmax(0,1fr);gap:6px 16px}}dt{{font-weight:600}}
@media(max-width:600px){{table{{font-size:13px}}dl{{grid-template-columns:1fr}}}}
</style></head><body>
<div class="hero">
 <div class="f"><p class="mute" style="color:inherit">Laptop benchmarks · updated {now:%a %d %b, %H:%M}</p>
  <div class="big">{done_n} / {len(plan)}</div><p>Spark runs finished on the laptop (then a ~1 h ingestion test).</p>
  <div class="bar"><i style="width:{pct_done:.1f}%"></i></div>
  <p><b>Estimated finish: {eta}</b></p></div>
 <div><p class="mute">Google Cloud (Dataproc)</p>
  <h1>{e(cloud_live['id'] + ': ' + cloud_live['state']) if cloud_live else 'All cloud runs done'}</h1>
  <p>Clusters alive now:</p><ul>{cl}</ul>
  <p class="mute">Project <code>{PROJ}</code>, region {REG}, bucket <code>gs://{PROJ}-bda</code>. Budget alert at 450 TRY (~$10).</p></div>
</div>
<div class="wrap">
<h2>What is running right now</h2>
<div class="now"><div><b>On the laptop (WSL)</b>{lap_now}</div><div><b>In Google Cloud</b>{cloud_now}</div></div>

<h2>Why we run all this</h2>
<p>The report must show two things. <b>Analytics:</b> how often listeners discover new tracks vs replay them, on all 351M events. <b>Systems:</b> why one ordinary computer struggles (pandas runs out of memory) and how Spark speeds up when you give it more cores (laptop threads) and more machines (cloud clusters). Every timing is repeated 3 times and we report the median.</p>

<h2>Cloud workflows</h2>
<p class="mute">Each workflow creates its own cluster, runs its steps, then deletes the cluster automatically, so we only pay while it runs. wf1 must finish first (it makes the data the others read).</p>
<div class="scroll"><table><tr><th>Step</th><th>State</th><th>Machines</th><th>Time</th><th>What it does</th></tr>{cloud_rows}</table></div>
<h2>Latest cloud jobs</h2>
<div class="scroll"><table><tr><th>Job</th><th>State</th><th>Cluster</th><th>Since</th></tr>{jb}</table></div>

<h2>Laptop runs</h2>
<p class="mute">Spark in local mode on the i9 laptop (20 threads, 15 GB for WSL). Threads = how many CPU cores Spark may use. % = share of users included (25% = users with id mod 4 = 0). Each combination is run 3 times.</p>
<div class="scroll"><table><tr><th>Users</th><th>Threads</th><th>Repeat</th><th>State</th><th>Time</th></tr>{lap_rows}</table></div>
{'<p>Other log lines:</p><ul>' + extra + '</ul>' if extra else ''}

<h2>Words used here</h2>
<dl>
<dt>Spark</dt><dd>A system that splits a big job into many small tasks and runs them in parallel on many cores or machines.</dd>
<dt>Dataproc</dt><dd>Google's service that rents you a ready-made Spark cluster by the minute.</dd>
<dt>Master / worker</dt><dd>The master plans the job; workers do the actual computing. More workers = more parallel tasks.</dd>
<dt>Workflow template (wf1…wf7)</dt><dd>A file listing: which cluster to create, which jobs to run in order. Google runs it and deletes the cluster at the end.</dd>
<dt>Parquet</dt><dd>A compressed, column-based file format; much faster to read than the original text (TSV) file.</dd>
<dt>Shuffle / partitions</dt><dd>Moving rows between tasks so all events of one user end up together; partitions = how many pieces that data is cut into.</dd>
<dt>AQE / cache</dt><dd>Spark settings we test: adaptive query execution (Spark re-plans during the run) and keeping data in memory for reuse.</dd>
<dt>DuckDB</dt><dd>A fast single-machine database engine; our baseline for "is one machine enough?".</dd>
<dt>Repeat (r1–r3)</dt><dd>The same run done 3 times so one slow run doesn't distort the result.</dd>
</dl>

<h2>Event log (today)</h2><ul>{ev}</ul>
<p class="mute" style="margin:40px 0">This page is a snapshot; Claude republishes it as runs progress.</p>
</div></body></html>"""
out = ROOT / "results/status/index.html"
out.write_text(page, encoding="utf-8")
print(out, done_n, "done; running", running, "; eta", eta)
