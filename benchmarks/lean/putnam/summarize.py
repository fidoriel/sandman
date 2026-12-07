#!/usr/bin/env python3
"""summarize.py <multi.sh output dir>: per pod wait/run time, concurrency, sandman latencies, cache, results."""
import json, re, sys, os, datetime as dt, csv
d = sys.argv[1]
ts = lambda s: dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
start, end = int(open(f"{d}/start").read()), int(open(f"{d}/end").read())
pods = json.load(open(f"{d}/pods.json"))["items"]
print(f"makespan {end - start}s, pods {len(pods)}")
print(f"{'problem':<18}{'wait':>6}{'run':>6}{'total':>7} {'exit':>4}  outcome / tokens / check")
waits, rows = [], []
for p in sorted(pods, key=lambda p: p["metadata"]["name"]):
    name = p["metadata"]["labels"]["challenge"].replace("-", "_")
    created = ts(p["metadata"]["creationTimestamp"])
    cs = (p["status"].get("containerStatuses") or [{}])[0].get("state", {}).get("terminated")
    if not cs:
        print(f"{name:<18} not finished ({p['status']['phase']})"); continue
    s, f = ts(cs["startedAt"]), ts(cs["finishedAt"])
    log = open(f"{d}/{name}.log").read() if os.path.exists(f"{d}/{name}.log") else ""
    oc = re.findall(r'"outcome": "(\w+)"', log); tk = re.findall(r'"total_tokens": (\d+)', log)
    chk = re.findall(r"^(PASS.*|FAIL.*)$", log, re.M)
    print(f"{name:<18}{s - created:>6.0f}{f - s:>6.0f}{f - created:>7.0f} {cs['exitCode']:>4}  {oc[-1] if oc else '?'} / {tk[-1] if tk else '?'} / {chk[-1][:40] if chk else '-'}")
    waits.append(s - created); rows.append((created, s, f))
if rows:
    print(f"wait for start: mean {sum(waits)/len(waits):.0f}s max {max(waits):.0f}s; sum of run times {sum(f - s for _, s, f in rows):.0f}s")
# timeline
try:
    t = list(csv.DictReader(open(f"{d}/timeline.csv")))
    t = [r for r in t if r.get("pending") not in (None, "")]
    if t:
        alloc = [float(r["allocated_mib"]) for r in t if r.get("allocated_mib")]
        print(f"max pending {max(int(r['pending']) for r in t)}, max running {max(int(r['running']) for r in t)}, max summed requests {max(float(r['requests_mib']) for r in t):.0f} MiB (spec)"
              + (f", {max(alloc):.0f} MiB (allocated)" if alloc else ""))
        nm = [r["node_mem"] for r in t if r.get("node_mem")]
        print("node memory samples:", nm[:1], "...", f"peak {max(nm, key=lambda x: float(re.sub('[A-Za-z]', '', x) or 0) * (1024 if 'GiB' in x else 1))}" if nm else "")
except Exception as e:
    print("timeline:", e)
# proxy
def rows_of(path):
    return [dict(re.findall(r"(\w+)=(\S+)", l)) for l in open(path)] if os.path.exists(path) else []
ips = {p["status"].get("podIP") for p in pods} - {None}
# only the requests of this run's pods (the proxy log may hold older runs)
pr = [r for r in rows_of(f"{d}/proxy.log") if r.get("remote", "").rsplit(":", 1)[0] in ips]
if pr:
    print(f"sandman requests {len(pr)}")
    for k in ("sleep_ms", "unsleep_ms", "scale_up_ms", "upstream_ms", "total_ms"):
        v = sorted(int(r[k]) for r in pr)
        print(f"  {k:<12} median {v[len(v)//2]:>7}  p90 {v[int(len(v)*0.9)]:>7}  max {v[-1]:>7}  sum {sum(v)/1000:.0f}s")
c = open(f"{d}/cachesim.log").read() if os.path.exists(f"{d}/cachesim.log") else ""
print(f"cachesim: hit {c.count('result=hit')} miss {c.count('result=miss')} replay-miss(504) {c.count('cache miss in replay')}")
err = open(f"{d}/proxy.err").read().count("ERROR") if os.path.exists(f"{d}/proxy.err") else 0
print(f"proxy errors: {err}")
