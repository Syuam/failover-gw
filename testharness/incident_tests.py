#!/usr/bin/env python3
"""Reverse tests reconstructed from real production incidents (pr/codex2api).

Incident sources (knowledge base):
  R1  2026-12-01 150 整机假死: TCP accept ok, userspace dead, zero bytes back
  R2  codex-首字延迟: upstream first-token 14-63s while client gives up
  R3  598 上游流提前结束: stream truncated pre-content / post-content
  R4  2026-11-03 401 误杀: one transient 401 during token refresh, upstream
      recovers immediately — codex2api cooled it 6h/24h, full outage
  R5  server_is_overloaded flap: intermittent 500/503 mixed with 200s
  R6  quota_exhausted across the whole pool: every candidate 503 -> 502 once
  R7  429 usage_limit_reached / pool_overloaded
  R8  499 client disconnect mid-wait must not punish the upstream
  R9  silent_stream: 200+SSE headers then zero bytes (app-level userspace death)
"""
import http.client
import json
import os
import socket
import subprocess
import sys
import threading
import time

BASE = "/home/ubuntu/tmp/fgw-test"
KEY = "test-master-key"
WIN = 3.0

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(("PASS " if cond else "FAIL ") + name + ("  -- " + str(detail) if detail and not cond else ""), flush=True)


def spawn_mock(tag, port, kind, scenario):
    log = open(os.path.join(BASE, "inc-mock-%s.log" % tag), "ab", buffering=0)
    env = dict(os.environ)
    env.update({"MOCK_PORT": str(port), "MOCK_NAME": "mock-%s" % tag,
                "MOCK_KIND": kind, "MOCK_SCENARIO": scenario})
    return subprocess.Popen(["python3", os.path.join(BASE, "mock_upstream.py")],
                            stdout=log, stderr=subprocess.STDOUT, env=env)


def spawn_blackhole(port):
    """TCP acceptor that never speaks: the 150-freeze signature in miniature."""
    code = (
        "import socket,time\n"
        "s=socket.socket();s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)\n"
        "s.bind(('127.0.0.1',%d));s.listen(64)\n"
        "time.sleep(3600)\n" % port
    )
    return subprocess.Popen(["python3", "-c", code],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def spawn_gw():
    log = open(os.path.join(BASE, "inc-failoverd.log"), "ab", buffering=0)
    return subprocess.Popen([os.path.join(BASE, "failoverd"),
                             "-config", os.path.join(BASE, "config.yaml")],
                            stdout=log, stderr=subprocess.STDOUT)


def wait_port(port, timeout=8.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            c = socket.create_connection(("127.0.0.1", port), timeout=1)
            c.close()
            return True
        except OSError:
            time.sleep(0.15)
    return False


def ctl(port, path):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
    c.request("GET", path)
    r = c.getresponse()
    data = r.read()
    c.close()
    return data


def set_scen(port, value):
    ctl(port, "/control/scenario?value=" + value)


def reset_hits(port):
    ctl(port, "/control/reset")


def hits(port):
    return json.loads(ctl(port, "/control/stats").decode())["hits"]


def healthz(key=KEY):
    c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=4)
    c.request("GET", "/healthz", headers={"Authorization": "Bearer " + key})
    r = c.getresponse()
    data = r.read().decode()
    c.close()
    return data


def chat(model="test-model", stream=True, key=KEY, timeout=25):
    body = json.dumps({"model": model, "stream": stream,
                       "messages": [{"role": "user", "content": "incident-%f" % time.time()}]})
    c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=timeout)
    t0 = time.time()
    c.request("POST", "/v1/chat/completions", body=body,
              headers={"Content-Type": "application/json", "Authorization": "Bearer " + key})
    r = c.getresponse()
    data = r.read()
    dt = time.time() - t0
    hdrs = {k.lower(): v for k, v in r.getheaders()}
    c.close()
    return r.status, data.decode(errors="replace"), hdrs, dt


def sse_concat(body):
    out = []
    for line in body.split("\n"):
        line = line.strip()
        if not line.startswith("data:") or line == "data: [DONE]":
            continue
        try:
            frame = json.loads(line[5:].strip())
        except Exception:
            continue
        for ch in frame.get("choices") or []:
            delta = ch.get("delta") or {}
            if delta.get("content"):
                out.append(delta["content"])
    return "".join(out)


def restart_gw(proc):
    proc.terminate()
    try:
        proc.wait(3)
    except subprocess.TimeoutExpired:
        proc.kill()
    p = spawn_gw()
    assert wait_port(19090)
    return p


def main():
    procs = []
    pa = spawn_mock("a", 19091, "openai", "healthy"); procs.append(pa)
    pb = spawn_mock("b", 19092, "openai", "healthy"); procs.append(pb)
    pc = spawn_mock("c", 19093, "anthropic", "healthy"); procs.append(pc)
    px = spawn_blackhole(19094); procs.append(px)   # cr-model primary: blackhole!
    for port in (19091, 19092, 19093, 19094):
        assert wait_port(port), "mock %d failed" % port
    gw = spawn_gw()
    assert wait_port(19090)
    print("== incident harness up (x = TCP blackhole on :19094) ==", flush=True)

    try:
        # ============ R1: 150-freeze — TCP accepts, zero bytes back ============
        # cr-model chain: mock-x (blackhole) -> mock-b
        st, body, hdrs, dt = chat(model="cr-model", stream=True)
        check("R1a blackhole upstream cut at window, failover to b",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b" and sse_concat(body) == "mock-b-ok",
              "st=%s up=%s dt=%.2f" % (st, hdrs.get("x-failover-upstream"), dt))
        check("R1b client wait ~ one window not infinite (150 incident: 30+ min hang)",
              WIN - 0.5 < dt < WIN + 2.0, "dt=%.2f" % dt)
        check("R1c blackhole now cooling, repeat request goes straight to b",
              "cooling" in healthz(), healthz()[:150])
        reset_hits(19092)
        st, body, hdrs, dt = chat(model="cr-model", stream=True)
        check("R1d second request skips dead upstream instantly",
              dt < 1.5 and hdrs.get("x-failover-upstream") == "mock-b", "dt=%.2f" % dt)

        # ============ R2: slow first token (13.9s avg real) — inside window it stays ============
        gw = restart_gw(gw)
        set_scen(19091, "slow_first")  # 1.2s then healthy
        st, body, hdrs, dt = chat(stream=True)
        check("R2a slow-but-inside-window upstream serves (no spurious failover)",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-a", "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        # beyond window -> failover (the 63s-max case)
        set_scen(19091, "stall")
        st, body, hdrs, dt = chat(stream=True)
        check("R2b beyond-window silence fails over instead of making client wait 63s",
              hdrs.get("x-failover-upstream") == "mock-b" and dt < WIN + 2.0, "dt=%.2f" % dt)
        set_scen(19091, "healthy")

        # ============ R9: silent_stream — 200 + SSE headers, zero bytes ============
        gw = restart_gw(gw)
        set_scen(19091, "silent_stream")
        st, body, hdrs, dt = chat(stream=True)
        check("R9a headers-but-no-bytes fails over (client sees nothing of the dead hop)",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b" and "mock-a" not in body,
              "st=%s up=%s" % (st, hdrs.get("x-failover-upstream")))
        check("R9b cut at window", dt < WIN + 2.0, "dt=%.2f" % dt)
        set_scen(19091, "healthy")

        # ============ R3: 598 truncated streams ============
        gw = restart_gw(gw)
        # pre-content truncation: empty_sse covers [DONE]-without-content; conn-drop pre-content:
        set_scen(19091, "empty_sse")
        st, body, hdrs, dt = chat(stream=True)
        check("R3a pre-content stream end fails over (598-class before first token)",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b", "st=%s up=%s" % (st, hdrs.get("x-failover-upstream")))
        # post-content truncation: partial delivered, never replayed
        gw = restart_gw(gw)
        set_scen(19091, "drop_after_commit")
        reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True)
        check("R3b post-content truncation: partial delivered truthfully, zero replay",
              st == 200 and sse_concat(body) == "mock-a-ok" and hits(19092) == 0,
              "text=%r hits_b=%s" % (sse_concat(body), hits(19092)))
        check("R3c truncated stream has no fake [DONE] appended",
              "data: [DONE]" not in body, body[-60:])
        set_scen(19091, "healthy")

        # ============ R4: transient 401 (the 6h-cooldown incident) ============
        gw = restart_gw(gw)
        set_scen(19091, "seq:err401,healthy,healthy,healthy,healthy,healthy,healthy,healthy")
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True)
        check("R4a transient 401 -> instant failover, client unaffected",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b", "st=%s up=%s" % (st, hdrs.get("x-failover-upstream")))
        check("R4b 401 does cool the upstream (credential fault class)",
              "mock-a" in healthz() and "cooling" in healthz(), healthz()[:150])
        # production comparison: codex2api cooled 6h with no revalidation.
        # failover-gw: cooldown_base 4s, then singleflight revalidation with real traffic.
        t0 = time.time()
        recovered_at = None
        while time.time() - t0 < 12:
            st, body, hdrs, dt = chat(stream=True)
            if hdrs.get("x-failover-upstream") == "mock-a" and st == 200:
                recovered_at = time.time() - t0
                break
            time.sleep(0.4)
        check("R4c traffic-driven revalidation recovers primary in seconds not 6h",
              recovered_at is not None and recovered_at < 10.0,
              "recovered_at=%s" % recovered_at)
        check("R4d revalidated upstream serves normally afterwards",
              sse_concat(body) == "mock-a-ok", sse_concat(body))

        # ============ R5: server_is_overloaded flap ============
        gw = restart_gw(gw)
        set_scen(19091, "seq:err503,err503,healthy,healthy,healthy,healthy,healthy")
        reset_hits(19091); reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True)
        check("R5a overloaded upstream (503) fails over, client unaffected",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b", "up=%s" % hdrs.get("x-failover-upstream"))
        # recovery timeline: the +4s probe may land on hit2 (still err503) which
        # escalates cooldown to 8s — the designed backoff. Recovery must complete
        # within the escalated window (4+8+probe), still cheap vs the production
        # incidents where overloads wedged channels for minutes.
        t0 = time.time()
        recovered = False
        while time.time() - t0 < 16:
            st, body, hdrs, dt = chat(stream=True)
            if hdrs.get("x-failover-upstream") == "mock-a":
                recovered = True
                break
            time.sleep(0.4)
        check("R5b flapping upstream rejoins after escalated backoff drains",
              recovered, "not recovered in 16s")

        # ============ R6: whole-pool quota exhaustion -> honest 502 ============
        gw = restart_gw(gw)
        for p in (19091, 19092, 19093):
            set_scen(p, "err503")
        st, body, hdrs, dt = chat(stream=True)
        check("R6 every candidate exhausted -> single fast 502 (not 30 retry storm)",
              st == 502 and dt < 6.0, "st=%s dt=%.2f" % (st, dt))
        n52 = 0
        t0 = time.time()
        for _ in range(3):
            st, body, hdrs, dt = chat(stream=True)
            if st == 502:
                n52 += 1
        check("R6b repeated attempts during pool exhaustion all fail fast (probes also fail fast)",
              n52 == 3, "n502=%d" % n52)
        for p in (19091, 19092, 19093):
            set_scen(p, "healthy")
        # pool recovery via fail-open probe
        time.sleep(0.3)
        st, body, hdrs, dt = chat(stream=True)
        check("R6c pool recovers through fail-open probing once upstreams heal",
              st == 200, "st=%s up=%s" % (st, hdrs.get("x-failover-upstream")))

        # ============ R7: 429 usage_limit_reached / pool_overloaded ============
        gw = restart_gw(gw)
        set_scen(19091, "flap429")  # 429,429 then healthy
        reset_hits(19091); reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True)
        check("R7a transient 429 absorbed by same-upstream backoff (no failover, no cooldown)",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-a" and hits(19092) == 0,
              "up=%s hits_b=%s" % (hdrs.get("x-failover-upstream"), hits(19092)))
        check("R7b 429 upstream not cooled (limit is transient backpressure)",
              "cooling" not in healthz(), healthz()[:150])
        # persistent 429 -> failover without cooldown (main suite T14, quick confirm)
        gw = restart_gw(gw)
        set_scen(19091, "err429")
        st, body, hdrs, dt = chat(stream=True)
        check("R7c persistent 429 fails over after retries, still no cooldown",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b" and "cooling" not in healthz(),
              "up=%s" % hdrs.get("x-failover-upstream"))
        set_scen(19091, "healthy")

        # ============ R8: 499 client disconnect must not punish upstream ============
        gw = restart_gw(gw)
        set_scen(19091, "slow_first")  # 1.2s to first byte
        # client connects and aborts after 0.5s — mid-wait
        body = json.dumps({"model": "test-model", "stream": True,
                           "messages": [{"role": "user", "content": "r8-impatient"}]})
        req = ("POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\n"
               "Content-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % (KEY, len(body))) + body
        s = socket.create_connection(("127.0.0.1", 19090), timeout=4)
        s.sendall(req.encode())
        time.sleep(0.5)
        s.close()  # client rage-quit, the 499 signature
        time.sleep(2.5)  # let the upstream actually deliver into the void
        hz = healthz()
        check("R8a client disconnect does not cool the upstream",
              "cooling" not in hz, hz[:150])
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True)
        check("R8b next request still starts at primary (unaffected)",
              hdrs.get("x-failover-upstream") == "mock-a", "up=%s" % hdrs.get("x-failover-upstream"))
        set_scen(19091, "healthy")

        # ============ R2c: reasoning-frame then silence (long-thinking dead) ============
        gw = restart_gw(gw)
        set_scen(19091, "role_then_stall")
        st, body, hdrs, dt = chat(stream=True)
        check("R2c reasoning/role activity does not reset window — hard budget enforced",
              hdrs.get("x-failover-upstream") == "mock-b" and dt < WIN + 2.0,
              "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        set_scen(19091, "healthy")

    finally:
        for p in procs:
            try:
                p.terminate()
            except Exception:
                pass
        try:
            gw.terminate()
        except Exception:
            pass
        time.sleep(0.3)

    fails = [r for r in RESULTS if not r[1]]
    print("\n== incident suite: %d checks, %d failed ==" % (len(RESULTS), len(fails)))
    for name, _, detail in fails:
        print("FAIL:", name, "--", detail)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
