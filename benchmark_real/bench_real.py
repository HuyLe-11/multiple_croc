#!/usr/bin/env python3
"""Real-machine croc benchmark (Windows + macOS + Linux).

Four machines on different networks, each runs ONE command for its role:

  May 1:  python bench_real.py relay-a            (+ in a 2nd terminal: receiver --slot r2)
  May 2:  python bench_real.py relay-b            (+ in a 2nd terminal: receiver --slot r3)
  May 3:  python bench_real.py sender
  May 4:  python bench_real.py receiver --slot r1

Every step of the plan has a deterministic croc code derived from the shared
session name, so senders and receivers meet on the relay by themselves; whoever
starts first waits/retries. Results go to results/<machine>/<role>.jsonl and are
merged by report_real.py.

Configuration: shared.json (identical on all machines) + machine.json (local
paths to croc/cloudflared, machine name). Run `python bench_real.py init` to
create both from the examples.
"""
import argparse
import hashlib
import http.server
import json
import os
import platform
import re
import shutil
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

try:
    import psutil  # optional: CPU/RSS/network sampling
except ImportError:  # pragma: no cover
    psutil = None

HERE = os.path.dirname(os.path.abspath(__file__))
IS_WIN = platform.system() == "Windows"
RELAY_PORTS = "9009,9010,9011,9012,9013"
RELAY_WS_PORT = 8080
CONTROL_PORT = 8090
RELAY_FLAGS = ["--fanout-buffer", "4194304", "--fanout-max-memory", "268435456", "--fanout-max-receivers", "8",
               "--fanout-min-rate", "262144", "--fanout-rate-window", "10s", "--fanout-stall-timeout", "15s",
               "--source-join-limit", "100000", "--room-join-limit", "100000"]
SLOW_RECV_RATE = "76800"  # bytes/s, below the 256 KiB/s fan-out kick threshold
PROGRESS_RE = re.compile(r"\(\s*([\d.]+)\s*([kMG]?B)?\s*/\s*([\d.]+)\s*([kMG]?B)")
UNIT = {"B": 1, "kB": 1e3, "MB": 1e6, "GB": 1e9}


def now():
    return time.time()


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ------------------------------------------------------------------ config
def load_config():
    shared_path = os.path.join(HERE, "shared.json")
    machine_path = os.path.join(HERE, "machine.json")
    for p in (shared_path, machine_path):
        if not os.path.exists(p):
            sys.exit(f"Thiếu {os.path.basename(p)}. Chạy: python bench_real.py init")
    cfg = json.load(open(shared_path, encoding="utf-8"))
    cfg.update(json.load(open(machine_path, encoding="utf-8")))
    cfg.setdefault("work_dir", "")
    cfg["work_dir"] = cfg["work_dir"] or os.path.join(HERE, "work")
    os.makedirs(cfg["work_dir"], exist_ok=True)
    cfg["results_dir"] = os.path.join(HERE, "results", cfg.get("machine_name") or socket.gethostname())
    os.makedirs(cfg["results_dir"], exist_ok=True)
    return cfg


def need(cfg, key, what):
    val = (cfg.get(key) or "").strip()
    if not val:
        sys.exit(f"Chưa điền '{key}' ({what}) trong config.")
    return val


def croc_path(cfg, version):
    return need(cfg, "croc_old" if version == "old" else "croc_new", f"đường dẫn croc bản {version}")


# ------------------------------------------------------------------ plan
def build_plan(cfg):
    """Identical on every machine as long as shared.json is identical."""
    steps = []
    dual_dyn = ["--transport", "relay", "--dual-relay", "--chunk-policy", "dynamic"]
    dual_par = ["--transport", "relay", "--dual-relay", "--chunk-policy", "parity"]
    fan = ["--receivers", "3", "--min-receivers", "3", "--wait-timeout", "30m"]
    cases = {
        "01": [("1A single", ["--transport", "relay"], ["r1"], {}, False, None),
               ("1B dual dynamic", dual_dyn, ["r1"], {}, False, None),
               ("1C dual parity", dual_par, ["r1"], {}, False, None)],
        "02": [("2 dual dynamic + kill B @30%", dual_dyn, ["r1"], {}, True, None)],
        "03": [("3 A direct + B cloudflare dynamic", dual_dyn, ["r1"], {}, False, "direct"),
               ("3 A direct + B cloudflare parity", dual_par, ["r1"], {}, False, "direct")],
        "04": [("4 fanout 1->3", ["--transport", "relay"] + fan, ["r1", "r2", "r3"],
                {s: ["--fanout"] for s in ("r1", "r2", "r3")}, False, None)],
        "05": [("5 fanout kick r3 + resume", ["--transport", "relay"] + fan, ["r1", "r2", "r3"],
                {"r1": ["--fanout"], "r2": ["--fanout"], "r3": ["--fanout", "--sim-recv-rate", SLOW_RECV_RATE]},
                False, "resume")],
        "06": [("6 dual fanout + kill B + kick r3", dual_dyn + fan, ["r1", "r2", "r3"],
                {"r1": ["--fanout"], "r2": ["--fanout"], "r3": ["--fanout", "--sim-recv-rate", SLOW_RECV_RATE]},
                True, None)],
    }
    has_direct = bool((cfg.get("relay_a_direct") or "").strip())
    for sc in cfg["scenarios"]:
        for name, flags, slots, rflags, kill, extra in cases[sc]:
            if extra == "direct" and not has_direct:
                continue  # scenario 03 needs a directly reachable relay A
            for mib in cfg["sizes_mib"]:
                for rep in range(int(cfg.get("reps", 1))):
                    for ver in cfg["versions"]:
                        sid = f"{sc}|{name}|{mib}|{rep}|{ver}"
                        steps.append({"id": sid, "scenario": sc, "case": name, "size_mib": mib, "rep": rep,
                                      "version": ver, "send_flags": flags, "slots": slots, "recv_flags": rflags,
                                      "kill": kill, "direct": extra == "direct", "resume_of": None})
                        if extra == "resume":
                            steps.append({"id": sid + "|resume", "scenario": sc, "case": name + " (resume r3)",
                                          "size_mib": mib, "rep": rep, "version": ver,
                                          "send_flags": ["--transport", "relay"], "slots": ["r3"], "recv_flags": {},
                                          "kill": False, "direct": False, "resume_of": sid})
    return steps


def step_code(cfg, step):
    h = hashlib.sha256((cfg["session"] + "|" + step["id"]).encode()).hexdigest()[:20]
    return f"bench-{h}"


def relay_addr(cfg, step):
    if step["direct"]:
        return need(cfg, "relay_a_direct", "IP:cổng relay A truy cập trực tiếp")
    return need(cfg, "relay_a_url", "địa chỉ relay A (wss://...trycloudflare.com/ws)")


def done_ids(path):
    ids = set()
    if os.path.exists(path):
        for line in open(path, encoding="utf-8"):
            if line.strip():
                ids.add(json.loads(line)["id"])
    return ids


def append(path, rec):
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec) + "\n")


# ------------------------------------------------------------------ measurement helpers
def rtt_probe(addr, tries=5):
    """TCP connect (+TLS for wss) time to a relay endpoint, median of tries, in ms."""
    if addr.startswith(("ws://", "wss://")):
        u = urllib.parse.urlparse(addr)
        host, port, tls = u.hostname, u.port or (443 if u.scheme == "wss" else 80), u.scheme == "wss"
    else:
        host, _, port = addr.rpartition(":")
        port, tls = int(port or 9009), False
    tcp, hs = [], []
    for _ in range(tries):
        try:
            t0 = time.perf_counter()
            s = socket.create_connection((host, port), timeout=10)
            t1 = time.perf_counter()
            if tls:
                s = ssl.create_default_context().wrap_socket(s, server_hostname=host)
                hs.append((time.perf_counter() - t1) * 1000)
            tcp.append((t1 - t0) * 1000)
            s.close()
        except OSError:
            pass
    med = lambda v: sorted(v)[len(v) // 2] if v else None
    return {"tcp_ms": med(tcp), "tls_ms": med(hs)}


class ProcMonitor(threading.Thread):
    """Samples a process (CPU/RSS) and system-wide network counters."""

    def __init__(self, proc, interval=0.5):
        super().__init__(daemon=True)
        self.proc, self.interval, self.samples, self.stop_flag = proc, interval, [], False

    def run(self):
        p = psutil.Process(self.proc.pid) if psutil else None
        if p:
            try:
                p.cpu_percent(None)
            except psutil.Error:
                p = None
        while not self.stop_flag and self.proc.poll() is None:
            row = {"t": now()}
            if psutil:
                net = psutil.net_io_counters()
                row.update(tx=net.bytes_sent, rx=net.bytes_recv)
                if p:
                    try:
                        with p.oneshot():
                            row.update(cpu=p.cpu_percent(None), rss=p.memory_info().rss)
                    except psutil.Error:
                        pass
            self.samples.append(row)
            time.sleep(self.interval)


def run_croc(cmd, env, cwd, timeout_s, on_progress=None):
    """Runs croc, parsing its progress bar. Returns dict with timings/progress."""
    full_env = dict(os.environ)
    full_env.update(env)
    out = {"cmd": [os.path.basename(cmd[0])] + cmd[1:], "start": now(), "progress": [], "tail": "", "info": []}
    proc = subprocess.Popen(cmd, cwd=cwd, env=full_env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            bufsize=0)
    mon = ProcMonitor(proc)
    mon.start()
    buf = b""
    tail = []
    last_frac = -1.0

    def reader():
        nonlocal buf, last_frac
        while True:
            chunk = proc.stdout.read(4096)
            if not chunk:
                break
            buf += chunk
            parts = re.split(rb"[\r\n]", buf)
            buf = parts.pop()
            for raw in parts:
                line = raw.decode("utf-8", "replace").strip()
                if not line:
                    continue
                if line.startswith(("[info]", "[warn]", "[error]")):
                    out["info"].append(line[:300])
                tail.append(line[:300])
                del tail[:-40]
                m = PROGRESS_RE.search(line)
                if m and "Hashing" not in line:
                    den = float(m.group(3)) * UNIT.get(m.group(4) or "B", 1)
                    num = float(m.group(1)) * UNIT.get(m.group(2) or m.group(4) or "B", 1)
                    if den > 0:
                        frac = min(num / den, 1.0)
                        if frac != last_frac:
                            last_frac = frac
                            out["progress"].append([now(), num])
                            if on_progress:
                                on_progress(frac)

    th = threading.Thread(target=reader, daemon=True)
    th.start()
    try:
        proc.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        proc.kill()
        out["timeout"] = True
        proc.wait()
    th.join(timeout=5)
    mon.stop_flag = True
    out["end"] = now()
    out["rc"] = proc.returncode
    out["tail"] = "\n".join(tail[-15:])
    out["samples"] = mon.samples
    return out


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(8 << 20)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def step_timeout(step):
    return max(1800, step["size_mib"] * 2**20 / 2e6)  # >= 30 min, or 2 MB/s worst case


# ------------------------------------------------------------------ sender
def ensure_payload(cfg, mib):
    path = os.path.join(cfg["work_dir"], f"payload_{mib}MiB.bin")
    hashes_path = os.path.join(cfg["work_dir"], "payload_hashes.json")
    hashes = json.load(open(hashes_path)) if os.path.exists(hashes_path) else {}
    name = os.path.basename(path)
    if not (os.path.exists(path) and os.path.getsize(path) == mib * 2**20 and name in hashes):
        log(f"tạo file thử {name} ...")
        h = hashlib.sha256()
        with open(path, "wb") as f:
            for _ in range(mib):
                b = os.urandom(1 << 20)
                f.write(b)
                h.update(b)
        hashes[name] = h.hexdigest()
        json.dump(hashes, open(hashes_path, "w"), indent=1)
    return path, hashes[name]


def control(cfg, action):
    url = need(cfg, "relay_b_control_url", "URL điều khiển relay B").rstrip("/") + "/" + action
    req = urllib.request.Request(url, method="POST", headers={"X-Token": need(cfg, "control_token", "token")})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.read().decode()
    except Exception as exc:  # noqa: BLE001
        return f"error: {exc}"


def wait_relay_b_healthy(cfg, timeout=120):
    u = urllib.parse.urlparse(need(cfg, "relay_b_url", "địa chỉ relay B"))
    if u.scheme not in ("ws", "wss"):
        return True
    health = ("https" if u.scheme == "wss" else "http") + "://" + u.netloc + "/healthz"
    end = now() + timeout
    while now() < end:
        try:
            with urllib.request.urlopen(health, timeout=10) as r:
                if r.status == 200:
                    return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(3)
    return False


def cmd_sender(cfg):
    out_path = os.path.join(cfg["results_dir"], "sender.jsonl")
    done = done_ids(out_path)
    plan = build_plan(cfg)
    log(f"sender: {len(plan)} bước, đã xong {len(done & {s['id'] for s in plan})}")
    for i, step in enumerate(plan, 1):
        if step["id"] in done:
            continue
        payload, digest = ensure_payload(cfg, step["size_mib"])
        relay = relay_addr(cfg, step)
        log(f"[{i}/{len(plan)}] {step['case']} | {step['size_mib']} MiB | bản {step['version']} -> chờ receiver {','.join(step['slots'])}")
        rec = {"id": step["id"], "role": "sender", "machine": cfg.get("machine_name"), "os": platform.platform(),
               "step": step, "payload_sha256": digest,
               "rtt_relay_a": rtt_probe(relay), "rtt_relay_b": rtt_probe(cfg.get("relay_b_url") or relay)}
        flags = list(step["send_flags"])
        if step["direct"]:
            flags += ["--relay2", need(cfg, "relay_b_url", "địa chỉ relay B")]
        cmd = [croc_path(cfg, step["version"]), "--no-local", "--no-update-check", "--no-compress",
               "--pass", cfg["relay_pass"], "--relay", relay, "send"] + flags + [payload]
        kill_state = {"ts": None}

        def on_progress(frac, st=step, ks=kill_state):
            if st["kill"] and ks["ts"] is None and frac >= 0.30:
                ks["ts"] = now()
                log(f"   30% -> tắt relay B: {control(cfg, 'kill')}")

        deadline = now() + step_timeout(step)
        attempts = []
        while True:
            res = run_croc(cmd, {"CROC_SECRET": step_code(cfg, step), "LOGGER": "info"}, cfg["work_dir"],
                           max(60, deadline - now()), on_progress)
            attempts.append(res)
            if res["rc"] == 0 or res["progress"] or now() > deadline - 30:
                break
            log("   chưa gặp được receiver, thử lại sau 5 s ...")
            time.sleep(5)
        if step["kill"]:
            if kill_state["ts"] is None:
                log(f"   (không thấy 30%) tắt relay B muộn: {control(cfg, 'kill')}")
            log(f"   bật lại relay B: {control(cfg, 'restart')}")
            rec["relay_b_back"] = wait_relay_b_healthy(cfg)
        rec.update(run=attempts[-1], attempts=len(attempts), kill_ts=kill_state["ts"])
        append(out_path, rec)
        log(f"   xong rc={attempts[-1]['rc']} trong {attempts[-1]['end'] - attempts[-1]['start']:.1f}s")
    log("sender: hết kế hoạch.")


# ------------------------------------------------------------------ receiver
def cmd_receiver(cfg, slot):
    out_path = os.path.join(cfg["results_dir"], f"receiver-{slot}.jsonl")
    done = done_ids(out_path)
    plan = [s for s in build_plan(cfg) if slot in s["slots"]]
    log(f"receiver {slot}: {len(plan)} bước")
    for i, step in enumerate(plan, 1):
        if step["id"] in done:
            continue
        rdir = os.path.join(cfg["work_dir"], f"recv_{slot}")
        if not step["resume_of"]:
            shutil.rmtree(rdir, ignore_errors=True)
        os.makedirs(rdir, exist_ok=True)
        relay = relay_addr(cfg, step)
        flags = list(step["recv_flags"].get(slot, []))
        log(f"[{i}/{len(plan)}] {step['case']} | {step['size_mib']} MiB | bản {step['version']} -> chờ sender")
        rec = {"id": step["id"], "role": "receiver", "slot": slot, "machine": cfg.get("machine_name"),
               "os": platform.platform(), "step": step, "rtt_relay_a": rtt_probe(relay)}
        cmd = [croc_path(cfg, step["version"]), "--no-local", "--no-update-check", "--yes", "--overwrite",
               "--pass", cfg["relay_pass"], "--relay", relay] + flags
        deadline = now() + step_timeout(step)
        expect_kick = slot == "r3" and "--sim-recv-rate" in flags
        attempts = []
        while True:
            res = run_croc(cmd, {"CROC_SECRET": step_code(cfg, step), "LOGGER": "info"}, rdir, max(60, deadline - now()))
            attempts.append(res)
            if res["rc"] == 0 or res["progress"] or now() > deadline - 30:
                break
            log("   chưa gặp được sender, thử lại sau 5 s ...")
            time.sleep(5)
        name = f"payload_{step['size_mib']}MiB.bin"
        target = os.path.join(rdir, name)
        rec["file_bytes"] = os.path.getsize(target) if os.path.exists(target) else 0
        rec["partial_exists"] = os.path.exists(target + ".partial")
        rec["sha256"] = sha256_file(target) if os.path.exists(target) and attempts[-1]["rc"] == 0 else None
        rec.update(run=attempts[-1], attempts=len(attempts), expect_kick=expect_kick)
        append(out_path, rec)
        log(f"   xong rc={attempts[-1]['rc']} trong {attempts[-1]['end'] - attempts[-1]['start']:.1f}s"
            + (" (bị kick như dự kiến)" if expect_kick and attempts[-1]["rc"] != 0 else ""))
        keep_for_resume = expect_kick and any(s["resume_of"] == step["id"] for s in plan)
        if not keep_for_resume:
            shutil.rmtree(rdir, ignore_errors=True)
    log(f"receiver {slot}: hết kế hoạch.")


# ------------------------------------------------------------------ relays
class Relay:
    def __init__(self, cfg, name, ws_port, peers):
        self.cfg, self.name, self.ws_port, self.peers = cfg, name, ws_port, peers
        self.proc, self.lock = None, threading.Lock()
        self.log_path = os.path.join(cfg["results_dir"], f"{name}.log")

    def start(self):
        with self.lock:
            if self.proc and self.proc.poll() is None:
                return "already running"
            croc = croc_path(self.cfg, self.cfg.get("relay_version", "new"))
            cmd = [croc, "--pass", self.cfg["relay_pass"], "relay", "--host", "127.0.0.1", "--ports",
                   self.cfg.get("relay_ports") or RELAY_PORTS, "--ws-listen", f"127.0.0.1:{self.ws_port}"] + RELAY_FLAGS
            if self.peers:
                cmd += ["--peers", self.peers]
            self.proc = subprocess.Popen(cmd, stdout=open(self.log_path, "a"), stderr=subprocess.STDOUT)
            return f"started pid {self.proc.pid}"

    def kill(self):
        with self.lock:
            if self.proc and self.proc.poll() is None:
                self.proc.kill()
                self.proc.wait()
                return "killed"
            return "not running"


def start_tunnel(cfg, port, label):
    cf = (cfg.get("cloudflared") or "").strip()
    if not cf:
        return None, None
    logf = os.path.join(cfg["results_dir"], f"cloudflared-{label}.log")
    proc = subprocess.Popen([cf, "tunnel", "--no-autoupdate", "--url", f"http://127.0.0.1:{port}"],
                            stdout=open(logf, "w"), stderr=subprocess.STDOUT)
    for _ in range(90):
        time.sleep(1)
        m = re.search(r"https://[a-z0-9-]+\.trycloudflare\.com", open(logf, encoding="utf-8", errors="replace").read())
        if m:
            return proc, m.group(0)
    return proc, None


def sample_relay(cfg, relay, stop):
    path = os.path.join(cfg["results_dir"], f"{relay.name}-timeseries.jsonl")
    p = None
    while not stop.is_set():
        row = {"t": now(), "running": bool(relay.proc and relay.proc.poll() is None)}
        if psutil:
            net = psutil.net_io_counters()
            row.update(tx=net.bytes_sent, rx=net.bytes_recv)
            if row["running"]:
                try:
                    if p is None or p.pid != relay.proc.pid:
                        p = psutil.Process(relay.proc.pid)
                        p.cpu_percent(None)
                    row.update(cpu=p.cpu_percent(None), rss=p.memory_info().rss)
                except psutil.Error:
                    p = None
        append(path, row)
        time.sleep(1)


def cmd_relay(cfg, which):
    peers = (cfg.get("relay_b_url") or "").strip() if which == "a" else (cfg.get("relay_a_url") or "").strip()
    ws_port = int(cfg.get("ws_port") or RELAY_WS_PORT)
    relay = Relay(cfg, f"relay-{which}", ws_port, peers)
    log(f"relay {which.upper()}: {relay.start()} (ws 127.0.0.1:{ws_port}, ports {cfg.get('relay_ports') or RELAY_PORTS})")
    if which == "a" and not peers:
        log("CẢNH BÁO: chưa có relay_b_url -> relay A sẽ không quảng bá relay B (dual-relay không bật).")
    procs = []
    tp, url = start_tunnel(cfg, ws_port, f"relay-{which}")
    if tp:
        procs.append(tp)
    if url:
        log(f"==> ĐỊA CHỈ RELAY {which.upper()} (gửi cho cả nhóm): {url.replace('https://', 'wss://')}/ws")
    else:
        log("Không có cloudflared (hoặc chưa lấy được URL). Nếu relay này mở cổng trực tiếp, dùng IP:9009.")
    info = {"relay": which, "url": url and url.replace("https://", "wss://") + "/ws"}
    if which == "b":
        token = need(cfg, "control_token", "token điều khiển")

        class H(http.server.BaseHTTPRequestHandler):
            def do_POST(self):  # noqa: N802
                if self.headers.get("X-Token") != token:
                    self.send_response(403)
                    self.end_headers()
                    return
                act = self.path.strip("/")
                msg = relay.kill() if act == "kill" else relay.start() if act == "restart" else "unknown"
                log(f"điều khiển: {act} -> {msg}")
                append(os.path.join(cfg["results_dir"], "relay-b-control.jsonl"), {"t": now(), "action": act, "result": msg})
                self.send_response(200)
                self.end_headers()
                self.wfile.write(msg.encode())

            def log_message(self, *a):
                pass

        control_port = int(cfg.get("control_port") or CONTROL_PORT)
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", control_port), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        cp, curl = start_tunnel(cfg, control_port, "control")
        if cp:
            procs.append(cp)
        if curl:
            log(f"==> URL ĐIỀU KHIỂN RELAY B (chỉ gửi cho máy sender): {curl}")
        info["control_url"] = curl
    json.dump(info, open(os.path.join(cfg["results_dir"], f"relay-{which}-urls.json"), "w"), indent=1)
    stop = threading.Event()
    threading.Thread(target=sample_relay, args=(cfg, relay, stop), daemon=True).start()
    log("Đang chạy. Giữ cửa sổ này mở tới khi cả nhóm xong; Ctrl+C để dừng.")
    try:
        while True:
            time.sleep(1)
            if relay.proc and relay.proc.poll() is not None and which == "a":
                log("relay A thoát bất thường -> khởi động lại")
                relay.start()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        relay.kill()
        for p in procs:
            p.kill()


# ------------------------------------------------------------------ init / plan
SHARED_EXAMPLE = {
    "session": "doi-ten-phien-chung",
    "relay_pass": "doi-mat-khau-relay",
    "relay_a_url": "",
    "relay_b_url": "",
    "relay_a_direct": "",
    "relay_b_control_url": "",
    "control_token": "doi-token-dieu-khien",
    "scenarios": ["01", "02", "03", "04", "05", "06"],
    "sizes_mib": [100, 500, 1024],
    "reps": 1,
    "versions": ["old", "new"],
}
MACHINE_EXAMPLE = {
    "machine_name": "may1",
    "croc_old": "",
    "croc_new": "",
    "cloudflared": "",
    "relay_version": "new",
    "work_dir": "",
}


def cmd_init():
    for name, data in (("shared.json", SHARED_EXAMPLE), ("machine.json", MACHINE_EXAMPLE)):
        p = os.path.join(HERE, name)
        if os.path.exists(p):
            print(f"{name} đã có, giữ nguyên.")
        else:
            json.dump(data, open(p, "w", encoding="utf-8"), indent=2, ensure_ascii=False)
            print(f"đã tạo {name}")
    if psutil is None:
        print("Gợi ý: cài psutil để đo CPU/RAM/mạng:  python -m pip install psutil")


def cmd_plan(cfg):
    for i, s in enumerate(build_plan(cfg), 1):
        print(f"{i:3}. {s['case']:<40} {s['size_mib']:>6} MiB  rep{s['rep']}  bản {s['version']:<3}  receivers {','.join(s['slots'])}"
              + ("  [tắt relay B @30%]" if s["kill"] else ""))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("role", choices=["init", "plan", "relay-a", "relay-b", "sender", "receiver"])
    ap.add_argument("--slot", choices=["r1", "r2", "r3"], help="receiver slot (r1 = máy 4, r2 = máy 1, r3 = máy 2)")
    a = ap.parse_args()
    if a.role == "init":
        return cmd_init()
    cfg = load_config()
    if a.role == "plan":
        return cmd_plan(cfg)
    if a.role == "relay-a":
        return cmd_relay(cfg, "a")
    if a.role == "relay-b":
        return cmd_relay(cfg, "b")
    if a.role == "sender":
        return cmd_sender(cfg)
    if not a.slot:
        sys.exit("receiver cần --slot r1|r2|r3")
    return cmd_receiver(cfg, a.slot)


if __name__ == "__main__":
    main()
