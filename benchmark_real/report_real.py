#!/usr/bin/env python3
"""Merges results/<machine>/*.jsonl from all four machines into one HTML report.

Usage:  python report_real.py [results_dir] [output.html]
Copy every machine's results/<machine>/ folder into results/ first.
"""
import glob
import json
import os
import statistics
import sys
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
RES = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "results")
DST = sys.argv[2] if len(sys.argv) > 2 else os.path.join(RES, "croc_real_report.html")


def load(pattern):
    rows = []
    for p in glob.glob(os.path.join(RES, "*", pattern)):
        for line in open(p, encoding="utf-8"):
            if line.strip():
                rows.append(json.loads(line))
    return rows


senders = {r["id"]: r for r in load("sender.jsonl")}
receivers = defaultdict(dict)
for r in load("receiver-*.jsonl"):
    receivers[r["id"]][r["slot"]] = r
relay_ts = {"relay-a": sorted(load("relay-a-timeseries.jsonl"), key=lambda x: x["t"]),
            "relay-b": sorted(load("relay-b-timeseries.jsonl"), key=lambda x: x["t"])}


def pct(v, p):
    if not v:
        return None
    s = sorted(v)
    k = (len(s) - 1) * p / 100
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def recv_metrics(rec, size, kill_ts=None):
    run = rec["run"]
    prog = run.get("progress") or []
    m = {"rc": run.get("rc"), "total_s": run["end"] - run["start"]}
    if not prog:
        return m
    first = next((t for t, b in prog if b > 0), prog[0][0])
    done = next((t for t, b in prog if b >= size * 0.999), None)
    end_t = done or prog[-1][0]
    m["handshake_s"] = first - run["start"]
    got = size if done else prog[-1][1]
    m["goodput"] = got / 1e6 / max(end_t - first, 1e-3)
    # interval throughput: system-wide rx counter when psutil was available, else progress bar
    s = [x for x in run.get("samples", []) if "rx" in x and first <= x["t"] <= end_t]
    rates = [((b["rx"] - a["rx"]) / 1e6) / (b["t"] - a["t"]) for a, b in zip(s, s[1:]) if b["t"] > a["t"]]
    if len(rates) < 3:
        rates = [((b2 - b1) / 1e6) / (t2 - t1) for (t1, b1), (t2, b2) in zip(prog, prog[1:]) if t2 > t1]
    if rates:
        m.update(p5=pct(rates, 5), p50=pct(rates, 50), p95=pct(rates, 95), p99=pct(rates, 99),
                 mean=statistics.fmean(rates))
    cpu = [x["cpu"] for x in run.get("samples", []) if "cpu" in x]
    rss = [x["rss"] for x in run.get("samples", []) if "rss" in x]
    if cpu:
        m["cpu"] = statistics.fmean(cpu)
    if rss:
        m["rss_mib"] = max(rss) / 2**20
    m["series"] = [[round(t - run["start"], 1), round(b / 1e6, 1)] for t, b in prog[:: max(1, len(prog) // 300)]]
    if kill_ts and first < kill_ts < end_t:
        before = [((b2 - b1) / 1e6) / (t2 - t1) for (t1, b1), (t2, b2) in zip(prog, prog[1:]) if t2 > t1 and t2 <= kill_ts]
        after = [(t1, t2, ((b2 - b1) / 1e6) / (t2 - t1)) for (t1, b1), (t2, b2) in zip(prog, prog[1:]) if t2 > t1 and t1 >= kill_ts]
        med = pct(before, 50) or 0
        rec_t = next((t2 for t1, t2, r in after if r >= 0.5 * med), None)
        m["recovery_s"] = (rec_t - kill_ts) if rec_t else None
    return m


def relay_window(name, t0, t1):
    rows = [r for r in relay_ts[name] if t0 <= r["t"] <= t1]
    if len(rows) < 2:
        return {}
    out = {}
    cpu = [r["cpu"] for r in rows if "cpu" in r]
    rss = [r["rss"] for r in rows if "rss" in r]
    if cpu:
        out["cpu"] = statistics.fmean(cpu)
    if rss:
        out["rss_mib"] = max(rss) / 2**20
    if "tx" in rows[0]:
        out["tx_mb"] = (rows[-1]["tx"] - rows[0]["tx"]) / 1e6
    return out


runs = []
for sid, s in senders.items():
    st = s["step"]
    size = st["size_mib"] * 2**20
    rr = receivers.get(sid, {})
    row = {"scenario": st["scenario"], "case": st["case"], "version": st["version"], "size": st["size_mib"],
           "rep": st["rep"], "sender_rc": s["run"]["rc"], "rtt_a": s["rtt_relay_a"].get("tcp_ms"),
           "rtt_b": s["rtt_relay_b"].get("tcp_ms"), "tls_a": s["rtt_relay_a"].get("tls_ms"),
           "dual": any("dual-relay: active" in l for l in s["run"].get("info", [])),
           "fallback": any("single relay" in l for l in s["run"].get("info", []))}
    scpu = [x["cpu"] for x in s["run"].get("samples", []) if "cpu" in x]
    srss = [x["rss"] for x in s["run"].get("samples", []) if "rss" in x]
    row["sender_cpu"] = statistics.fmean(scpu) if scpu else None
    row["sender_rss"] = max(srss) / 2**20 if srss else None
    row["receivers"] = {}
    for slot, r in rr.items():
        m = recv_metrics(r, size, s.get("kill_ts"))
        m["sha_ok"] = r.get("sha256") == s["payload_sha256"]
        m["expect_kick"] = r.get("expect_kick")
        row["receivers"][slot] = m
    for name in ("relay-a", "relay-b"):
        row[name] = relay_window(name, s["run"]["start"], s["run"]["end"])
    txa, txb = row["relay-a"].get("tx_mb"), row["relay-b"].get("tx_mb")
    if txa is not None and txb is not None and txa + txb > 0:
        row["b_share"] = txb / (txa + txb) * 100
    runs.append(row)


def fast(row):
    return {k: v for k, v in row["receivers"].items() if not v.get("expect_kick")}


def ok(row):
    f = fast(row)
    return bool(f) and all(v.get("sha_ok") for v in f.values())


METRICS = [
    ("goodput", "Goodput (receiver chậm nhất)", "MB/s", lambda r: min(v.get("goodput") or 0 for v in fast(r).values()) or None),
    ("p50", "Throughput p50", "MB/s", lambda r: min((v.get("p50") or 0) for v in fast(r).values()) or None),
    ("p95", "Throughput p95", "MB/s", lambda r: min((v.get("p95") or 0) for v in fast(r).values()) or None),
    ("p99", "Throughput p99", "MB/s", lambda r: min((v.get("p99") or 0) for v in fast(r).values()) or None),
    ("p5", "Throughput p5 (đuôi thấp)", "MB/s", lambda r: min((v.get("p5") or 0) for v in fast(r).values()) or None),
    ("total", "Tổng thời gian (receiver chậm nhất)", "s", lambda r: max(v.get("total_s") or 0 for v in fast(r).values()) or None),
    ("handshake", "Thời gian tới byte đầu", "s", lambda r: max(v.get("handshake_s") or 0 for v in fast(r).values()) or None),
    ("rtt_a", "RTT TCP sender→relay A", "ms", lambda r: r.get("rtt_a")),
    ("rtt_b", "RTT TCP sender→relay B", "ms", lambda r: r.get("rtt_b")),
    ("b_share", "Tỉ lệ byte gửi qua relay B (theo card mạng máy relay)", "%", lambda r: r.get("b_share")),
    ("relay_a_cpu", "CPU relay A", "%", lambda r: r["relay-a"].get("cpu")),
    ("relay_b_cpu", "CPU relay B", "%", lambda r: r["relay-b"].get("cpu")),
    ("relay_a_rss", "RSS đỉnh relay A", "MiB", lambda r: r["relay-a"].get("rss_mib")),
    ("relay_b_rss", "RSS đỉnh relay B", "MiB", lambda r: r["relay-b"].get("rss_mib")),
    ("sender_cpu", "CPU sender", "%", lambda r: r.get("sender_cpu")),
    ("sender_rss", "RSS đỉnh sender", "MiB", lambda r: r.get("sender_rss")),
    ("recv_cpu", "CPU receiver (trung bình)", "%", lambda r: statistics.fmean([v["cpu"] for v in fast(r).values() if v.get("cpu") is not None]) if any(v.get("cpu") is not None for v in fast(r).values()) else None),
    ("recovery", "Failover: thời gian hồi tốc độ ≥50%", "s", lambda r: max((v.get("recovery_s") or 0) for v in fast(r).values()) or None),
    ("spread", "Fan-out: chênh lệch hoàn tất", "s", lambda r: (max(t) - min(t)) if len(t := [v["total_s"] for v in fast(r).values() if v.get("total_s")]) > 1 else None),
    ("kick", "r3 bị kick sau", "s", lambda r: next((v.get("total_s") for v in r["receivers"].values() if v.get("expect_kick")), None)),
]
MID = {m[0]: m for m in METRICS}
sizes = sorted({r["size"] for r in runs})
cases = sorted({(r["scenario"], r["case"]) for r in runs})
agg = defaultdict(lambda: defaultdict(list))
fails = defaultdict(int)
series = {}
for r in runs:
    key = (r["scenario"], r["case"])
    if not ok(r):
        fails[(key, r["version"])] += 1
        continue
    for mid, *_ in METRICS:
        try:
            v = MID[mid][3](r)
        except Exception:  # noqa: BLE001
            v = None
        if v is not None:
            agg[(key, mid)][(r["version"], r["size"])].append(v)
    if r["size"] == max(sizes) and r["rep"] == 0:
        f = fast(r)
        if f:
            series.setdefault(key, {})[r["version"]] = f[sorted(f)[0]].get("series", [])

data = {"sizes": sizes, "cases": [], "metrics": {m[0]: {"label": m[1], "unit": m[2]} for m in METRICS}, "n": len(runs)}
for key in cases:
    entry = {"scenario": key[0], "case": key[1], "fails": {v: fails[(key, v)] for v in ("old", "new")},
             "series": series.get(key, {}), "metrics": {}}
    for mid, *_ in METRICS:
        vals = {}
        for ver in ("old", "new"):
            vals[ver] = [(lambda x: {"mean": statistics.fmean(x), "min": min(x), "max": max(x), "n": len(x)} if x else None)(
                agg[(key, mid)].get((ver, s), [])) for s in sizes]
        if any(a for v in vals.values() for a in v):
            entry["metrics"][mid] = vals
    data["cases"].append(entry)

HTML = r"""<!doctype html><html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>croc trên 4 máy thật</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.min.js"></script>
<style>
:root{color-scheme:light;--s0:#f7f7f5;--s1:#fff;--bd:#e3e3e0;--tx:#191919;--tx2:#666;--grid:#ececea;--c1:#257de0;--c2:#f47230;--up:#008a17;--dn:#c62f30}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){color-scheme:dark;--s0:#121212;--s1:#191919;--bd:#2e2e2e;--tx:#efefef;--tx2:#9c9c9c;--grid:#2a2a2a;--c1:#338ced;--c2:#e76624;--up:#0aac23;--dn:#eb6263}}
:root[data-theme="dark"]{color-scheme:dark;--s0:#121212;--s1:#191919;--bd:#2e2e2e;--tx:#efefef;--tx2:#9c9c9c;--grid:#2a2a2a;--c1:#338ced;--c2:#e76624;--up:#0aac23;--dn:#eb6263}
*{box-sizing:border-box}body{margin:0;background:var(--s0);color:var(--tx);font:14px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
main{max-width:1280px;margin:0 auto;padding:24px 16px 64px}h1{font-size:22px;margin:0 0 4px}h2{font-size:18px;margin:36px 0 8px}h3{font-size:15px;margin:18px 0 8px}
p{color:var(--tx2)}.legend{display:flex;gap:20px;flex-wrap:wrap;margin:10px 0}.sw{display:inline-block;width:14px;height:3px;border-radius:2px;vertical-align:middle;margin-right:6px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(290px,1fr));gap:12px}.card{background:var(--s1);border:1px solid var(--bd);border-radius:10px;padding:12px;min-width:0}
.card h4{margin:0 0 6px;font-size:13px}.card .u{font-weight:400;color:var(--tx2)}.box{position:relative;height:180px}.wide .box{height:240px}
.tw{overflow-x:auto;background:var(--s1);border:1px solid var(--bd);border-radius:10px}table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums;font-size:13px}
th,td{border-bottom:1px solid var(--bd);padding:6px 8px;text-align:right;white-space:nowrap}th:nth-child(-n+2),td:nth-child(-n+2){text-align:left}.up{color:var(--up)}.dn{color:var(--dn)}
</style></head><body><main>
<h1>croc trên 4 máy thật: bản cũ vs bản mới</h1>
<p>Máy 1 = relay A (+ receiver r2), máy 2 = relay B (+ receiver r3), máy 3 = sender, máy 4 = receiver r1; relay qua Cloudflare Quick Tunnel trên Internet thật. <span id="n"></span>
Lần chạy mà receiver chính không nhận đúng file (SHA khác sender) bị loại khỏi số liệu hiệu năng.</p>
<div class="legend"><span><span class="sw" style="background:var(--c1)"></span>Bản cũ</span><span><span class="sw" style="background:var(--c2)"></span>Bản mới</span></div>
<h2>Tóm tắt goodput (MB/s)</h2><div class="tw"><table id="sum"></table></div><div id="cases"></div></main>
<script>
const D=__DATA__,css=n=>getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const f=v=>v==null?"—":(Math.abs(v)>=100?v.toFixed(0):Math.abs(v)>=10?v.toFixed(1):v.toFixed(2));
const L=s=>s>=1024?(s/1024)+" GiB":s+" MiB";document.getElementById("n").textContent=D.n+" lần chạy.";
let h="<tr><th>Kịch bản</th><th>Trường hợp</th>"+D.sizes.map(s=>`<th>${L(s)} cũ</th><th>${L(s)} mới</th><th>Δ</th>`).join("")+"<th>Lỗi (cũ/mới)</th></tr>";
D.cases.forEach(c=>{const g=c.metrics.goodput;h+=`<tr><td>${c.scenario}</td><td>${c.case}</td>`+D.sizes.map((s,i)=>{const b=g&&g.old[i],n=g&&g.new[i],d=b&&n?(n.mean/b.mean-1)*100:null;
return `<td>${b?f(b.mean):"—"}</td><td>${n?f(n.mean):"—"}</td><td class="${d==null?"":d>=3?"up":d<=-3?"dn":""}">${d==null?"—":(d>0?"+":"")+d.toFixed(0)+"%"}</td>`}).join("")+`<td>${c.fails.old}/${c.fails.new}</td></tr>`});
document.getElementById("sum").innerHTML=h;
const root=document.getElementById("cases"),jobs=[];
const ds=(l,a,c)=>({label:l,data:a.map(x=>x?x.mean:null),agg:a,borderColor:c,backgroundColor:c,borderWidth:2,pointRadius:4,pointHoverRadius:6,spanGaps:true});
D.cases.forEach(c=>{const s=document.createElement("section");s.innerHTML=`<h2>${c.scenario} · ${c.case}</h2>`;const g=document.createElement("div");g.className="grid";s.appendChild(g);root.appendChild(s);
Object.entries(c.metrics).forEach(([id,v])=>{const m=D.metrics[id],k=document.createElement("div");k.className="card";k.innerHTML=`<h4>${m.label} <span class="u">(${m.unit})</span></h4><div class="box"><canvas></canvas></div>`;g.appendChild(k);
jobs.push(()=>new Chart(k.querySelector("canvas"),{type:"line",data:{labels:D.sizes.map(L),datasets:[ds("Bản cũ",v.old,css("--c1")),ds("Bản mới",v.new,css("--c2"))]},
options:{responsive:true,maintainAspectRatio:false,animation:false,interaction:{mode:"index",intersect:false},plugins:{legend:{display:false},tooltip:{callbacks:{label:x=>{const a=x.dataset.agg[x.dataIndex];return `${x.dataset.label}: ${f(x.parsed.y)} ${m.unit}`+(a&&a.n>1?` (min ${f(a.min)}, max ${f(a.max)}, n=${a.n})`:"")}}}},
scales:{x:{grid:{display:false},ticks:{color:css("--tx2")}},y:{beginAtZero:true,grid:{color:css("--grid")},border:{display:false},ticks:{color:css("--tx2"),maxTicksLimit:5,callback:f}}}}}))});
if(c.series&&(c.series.old||c.series.new)){const k=document.createElement("div");k.className="card wide";k.style.gridColumn="1/-1";k.innerHTML=`<h4>Dữ liệu đã nhận theo thời gian — ${L(Math.max(...D.sizes))} <span class="u">(MB theo giây)</span></h4><div class="box"><canvas></canvas></div>`;g.appendChild(k);
const mk=(l,p,co)=>({label:l,data:(p||[]).map(q=>({x:q[0],y:q[1]})),borderColor:co,backgroundColor:co,borderWidth:2,pointRadius:0});
jobs.push(()=>new Chart(k.querySelector("canvas"),{type:"line",data:{datasets:[mk("Bản cũ",c.series.old,css("--c1")),mk("Bản mới",c.series.new,css("--c2"))]},options:{responsive:true,maintainAspectRatio:false,animation:false,parsing:false,
plugins:{legend:{labels:{color:css("--tx2"),boxHeight:2}}},scales:{x:{type:"linear",grid:{display:false},ticks:{color:css("--tx2")}},y:{beginAtZero:true,grid:{color:css("--grid")},ticks:{color:css("--tx2")}}}}}))}});
jobs.forEach(j=>j());
</script></body></html>"""
os.makedirs(os.path.dirname(DST), exist_ok=True)
open(DST, "w", encoding="utf-8").write(HTML.replace("__DATA__", json.dumps(data)))
print(f"{DST}: {len(runs)} bước, {sum(fails.values())} bước lỗi")
