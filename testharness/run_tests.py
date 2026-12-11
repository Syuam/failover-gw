#!/usr/bin/env python3
"""End-to-end failover tests for failover-gw using three mock upstreams.

Layout:
  mock-a (openai, prio 3) :19091    mock-b (openai, prio 2) :19092
  mock-c (anthropic, prio 1) :19093 mock-x (connrefused lab) :19094
  failoverd :19090
"""
import http.client
import json
import os
import subprocess
import sys
import time

BASE = "/home/ubuntu/tmp/fgw-test"
GW = "127.0.0.1:19090"
KEY = "test-master-key"
WIN = 3.0  # configured stream window

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(("PASS " if cond else "FAIL ") + name + ("  -- " + str(detail) if detail and not cond else ""), flush=True)


def spawn_mock(tag, port, kind, scenario):
    log = open(os.path.join(BASE, "mock-%s.log" % tag), "ab", buffering=0)
    env = dict(os.environ)
    env.update({"MOCK_PORT": str(port), "MOCK_NAME": "mock-%s" % tag,
                "MOCK_KIND": kind, "MOCK_SCENARIO": scenario})
    p = subprocess.Popen(["python3", os.path.join(BASE, "mock_upstream.py")],
                         stdout=log, stderr=subprocess.STDOUT, env=env)
    return p


def spawn_gw():
    log = open(os.path.join(BASE, "failoverd.log"), "ab", buffering=0)
    return subprocess.Popen([os.path.join(BASE, "failoverd"),
                             "-config", os.path.join(BASE, "config.yaml")],
                            stdout=log, stderr=subprocess.STDOUT)


def wait_port(port, timeout=8.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            c.connect()
            c.close()
            return True
        except OSError:
            time.sleep(0.15)
    return False


def ctl(tag_port, path):
    c = http.client.HTTPConnection("127.0.0.1", tag_port, timeout=4)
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


def last_model(port):
    return json.loads(ctl(port, "/control/stats").decode()).get("last_model")


def chat(model="test-model", stream=True, key=KEY, timeout=25):
    body = json.dumps({"model": model, "stream": stream,
                       "messages": [{"role": "user", "content": "ping-%f" % time.time()}]})
    c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=timeout)
    t0 = time.time()
    c.request("POST", "/v1/chat/completions", body=body,
              headers={"Content-Type": "application/json",
                       "Authorization": "Bearer " + (key or "")})
    r = c.getresponse()
    data = r.read()
    dt = time.time() - t0
    hdrs = {k.lower(): v for k, v in r.getheaders()}
    c.close()
    return r.status, data.decode(errors="replace"), hdrs, dt


def sse_concat(body):
    """Reassemble visible text from an OpenAI SSE stream body."""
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


def healthz(key=KEY):
    c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=4)
    c.request("GET", "/healthz", headers={"Authorization": "Bearer " + key})
    r = c.getresponse()
    data = r.read().decode()
    c.close()
    return data


def restart_gw(proc):
    proc.terminate()
    try:
        proc.wait(3)
    except subprocess.TimeoutExpired:
        proc.kill()
    p = spawn_gw()
    assert wait_port(19090), "gateway did not come back"
    return p


def main():
    procs = []
    pa = spawn_mock("a", 19091, "openai", "healthy"); procs.append(pa)
    pb = spawn_mock("b", 19092, "openai", "healthy"); procs.append(pb)
    pc = spawn_mock("c", 19093, "anthropic", "healthy"); procs.append(pc)
    px = spawn_mock("x", 19094, "openai", "healthy"); procs.append(px)
    for port in (19091, 19092, 19093, 19094):
        assert wait_port(port), "mock on %d failed to start" % port
    gw = spawn_gw()
    assert wait_port(19090), "failoverd failed to start"
    print("== harness up ==", flush=True)

    try:
        # ---------- T1 happy path ----------
        st, body, hdrs, dt = chat(stream=True)
        check("T1a stream delivered by primary", st == 200 and sse_concat(body) == "mock-a-ok" and "data: [DONE]" in body,
              "st=%s body=%.120s" % (st, body))
        check("T1b X-Failover-Upstream=mock-a", hdrs.get("x-failover-upstream") == "mock-a", hdrs)
        st, body, hdrs, dt = chat(stream=False)
        check("T2a nonstream 200 json", st == 200 and "mock-a-ok" in body, "st=%s body=%.120s" % (st, body))
        try:
            j = json.loads(body)
            check("T2b nonstream content value", j["choices"][0]["message"]["content"] == "mock-a-ok", body[:160])
        except Exception as e:
            check("T2b nonstream content value", False, str(e))
        check("T2c model rewritten upstream", last_model(19091) == "gpt-a",
              "last_model=%s" % last_model(19091))
        st, body, hdrs, dt = chat(model="nope")
        check("T3 unconfigured model 404", st == 404, "st=%s" % st)
        st, body, hdrs, dt = chat(key="wrong-key")
        check("T4 bad master key 401", st == 401, "st=%s" % st)
        c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=4)
        c.request("GET", "/healthz")
        r = c.getresponse(); r.read(); c.close()
        check("T4b /healthz requires master key", r.status == 401, "st=%s" % r.status)
        c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=4)
        c.request("GET", "/metrics")
        r = c.getresponse(); r.read(); c.close()
        check("T4c /metrics requires master key", r.status == 401, "st=%s" % r.status)
        c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=4)
        c.request("GET", "/v1/models")
        r = c.getresponse(); r.read(); c.close()
        check("T4d /v1/models requires master key", r.status == 401, "st=%s" % r.status)
        hz = healthz()
        check("T4e healthz lists all upstreams incl. healthy", '"mock-a"' in hz and '"mock-c"' in hz, hz[:160])

        # ---------- T5 window expiry (silent upstream) ----------
        for p in (19091, 19092, 19093):
            reset_hits(p)
        set_scen(19091, "stall")
        st, body, hdrs, dt = chat(stream=True)
        check("T5a silent primary -> failover to mock-b",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b" and sse_concat(body) == "mock-b-ok",
              "st=%s up=%s body=%.100s" % (st, hdrs.get("x-failover-upstream"), body))
        check("T5b total time ~ one window", WIN - 0.4 < dt < WIN + 2.5, "dt=%.2f" % dt)
        check("T5c no primary bytes leaked", "mock-a" not in body, body[:120])
        check("T5d primary actually attempted", hits(19091) == 1, "hits_a=%s" % hits(19091))
        # cooldown: primary now cooling, next request must skip it
        reset_hits(19091); reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True)
        check("T6a cooling primary skipped (straight to b)",
              hdrs.get("x-failover-upstream") == "mock-b" and dt < WIN, "dt=%.2f up=%s" % (dt, hdrs.get("x-failover-upstream")))
        check("T6b cooling primary not even attempted", hits(19091) == 0, "hits_a=%s" % hits(19091))
        check("T6c healthz shows cooling", "cooling" in healthz(), healthz()[:160])
        # cooldown expiry + success reset
        set_scen(19091, "healthy")
        time.sleep(4.3)
        st, body, hdrs, dt = chat(stream=True)
        check("T7 primary re-admitted after cooldown expiry",
              hdrs.get("x-failover-upstream") == "mock-a" and sse_concat(body) == "mock-a-ok",
              "up=%s" % hdrs.get("x-failover-upstream"))

        # ---------- T8 5xx failover + cooldown ----------
        gw = restart_gw(gw)
        set_scen(19091, "err500")
        reset_hits(19091); reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True)
        check("T8a 500 -> failover mock-b", st == 200 and sse_concat(body) == "mock-b-ok",
              "st=%s body=%.100s" % (st, body))
        check("T8b 500 cools the primary", "cooling" in healthz(), healthz()[:160])
        check("T8c failover is fast (no window wait)", dt < 2.0, "dt=%.2f" % dt)

        # ---------- T9 empty stream delivery ----------
        gw = restart_gw(gw)
        set_scen(19091, "empty_sse")
        st, body, hdrs, dt = chat(stream=True)
        check("T9 empty SSE ([DONE] no content) -> failover",
              st == 200 and sse_concat(body) == "mock-b-ok" and hdrs.get("x-failover-upstream") == "mock-b",
              "st=%s body=%.100s" % (st, body))

        # ---------- T10 empty nonstream json ----------
        set_scen(19091, "empty_json")
        st, body, hdrs, dt = chat(stream=False)
        check("T10 empty-json 200 -> failover",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b",
              "st=%s up=%s body=%.100s" % (st, hdrs.get("x-failover-upstream"), body))

        # ---------- T11 drop after commit: NEVER replay ----------
        gw = restart_gw(gw)
        set_scen(19091, "drop_after_commit")
        set_scen(19092, "healthy")
        reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True)
        check("T11a committed stream: partial content delivered",
              st == 200 and sse_concat(body) == "mock-a-ok", "st=%s body=%.140s" % (st, body))
        check("T11b NO failover after commit (no mock-b bytes)",
              "mock-b-ok" not in body, body[:160])
        check("T11b2 mock-b never attempted", hits(19092) == 0, "hits_b=%s" % hits(19092))
        check("T11c truncated stream has no [DONE]", "data: [DONE]" not in body, body[-80:])

        # ---------- T12 slow first token inside window ----------
        gw = restart_gw(gw)
        set_scen(19091, "slow_first")
        st, body, hdrs, dt = chat(stream=True)
        check("T12 slow-but-inside-window stays on primary",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-a" and dt > 1.0,
              "st=%s up=%s dt=%.2f" % (st, hdrs.get("x-failover-upstream"), dt))

        # ---------- T13 429 backoff then success on SAME upstream ----------
        gw = restart_gw(gw)
        set_scen(19091, "flap429")
        reset_hits(19091); reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True)
        check("T13a 429 x2 then success on primary itself",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-a",
              "st=%s up=%s" % (st, hdrs.get("x-failover-upstream")))
        check("T13b primary hit 3 times (0.8s+1.6s backoff)",
              hits(19091) == 3 and dt > 2.2, "hits_a=%s dt=%.2f" % (hits(19091), dt))
        check("T13c mock-b untouched", hits(19092) == 0, "hits_b=%s" % hits(19092))

        # ---------- T14 persistent 429 -> failover, NO cooldown ----------
        gw = restart_gw(gw)
        set_scen(19091, "err429")
        reset_hits(19091); reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True)
        check("T14a persistent 429 -> failover mock-b",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b",
              "st=%s up=%s" % (st, hdrs.get("x-failover-upstream")))
        check("T14b primary hit 3 times total", hits(19091) == 3, "hits_a=%s" % hits(19091))
        check("T14c 429 does NOT cool the upstream", "cooling" not in healthz(), healthz()[:200])
        # prove not cooled: next request starts at primary again (429 backoff) and lands on b
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True)
        check("T14d next request still tries primary first", hits(19091) == 3, "hits_a=%s" % hits(19091))

        # ---------- T15 request fault 400: failover but no cooldown ----------
        gw = restart_gw(gw)
        set_scen(19091, "err400")
        set_scen(19092, "err400")
        set_scen(19093, "err400")
        st, body, hdrs, dt = chat(stream=True)
        check("T15a all-400 surfaces as 400 not 502", st == 400, "st=%s" % st)
        check("T15b 400 does not cool upstreams", "cooling" not in healthz(), healthz()[:200])
        set_scen(19093, "healthy")

        # ---------- T16 credential fault 401: failover WITH cooldown ----------
        gw = restart_gw(gw)
        set_scen(19091, "err401")
        set_scen(19092, "healthy")
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True)
        check("T16a 401 -> failover mock-b", st == 200 and sse_concat(body) == "mock-b-ok", "st=%s" % st)
        check("T16b 401 cools the upstream", "cooling" in healthz(), healthz()[:200])
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True)
        check("T16c cooled 401-upstream skipped next time", hits(19091) == 0, "hits_a=%s" % hits(19091))

        # ---------- T17 connection refused ----------
        px.terminate()
        try:
            px.wait(3)
        except subprocess.TimeoutExpired:
            px.kill()
        time.sleep(0.4)
        st, body, hdrs, dt = chat(model="cr-model", stream=True)
        check("T17 conn-refused primary -> failover mock-b",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b" and dt < 2.5,
              "st=%s up=%s dt=%.2f" % (st, hdrs.get("x-failover-upstream"), dt))
        px = spawn_mock("x", 19094, "openai", "healthy")
        procs.append(px)
        wait_port(19094)

        # ---------- T18 all cooling -> fail-open probe ----------
        gw = restart_gw(gw)
        for p in (19091, 19092, 19093):
            set_scen(p, "err500")
        st, body, hdrs, dt = chat(stream=True)
        check("T18a every upstream failing -> 502", st == 502, "st=%s" % st)
        hz = healthz()
        check("T18b all three cooling", hz.count("cooling") >= 3, hz[:200])
        # now revive ONLY the anthropic backup; probes should reach it
        set_scen(19093, "healthy")
        st, body, hdrs, dt = chat(stream=True)
        check("T18c fail-open probe reaches revived backup",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-c" and sse_concat(body) == "mock-c-ok",
              "st=%s up=%s body=%.100s" % (st, hdrs.get("x-failover-upstream"), body))
        # failed probes re-cool with backoff (half-open breaker semantics):
        # the very next request must NOT probe mock-a again inside its cooldown
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True)
        check("T18d failed probe re-cools: next request skips the dead primary",
              hits(19091) == 0 and hdrs.get("x-failover-upstream") == "mock-c",
              "hits_a=%s up=%s" % (hits(19091), hdrs.get("x-failover-upstream")))
        # the probe failure escalated cooldown to level 2 (cooldown_max=8s):
        # a probe 4.5s later must still be suppressed (proves escalation)
        time.sleep(4.5)
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True)
        check("T18e1 escalated re-cool suppresses probe at +4.5s",
              hits(19091) == 0 and hdrs.get("x-failover-upstream") == "mock-c",
              "hits_a=%s up=%s" % (hits(19091), hdrs.get("x-failover-upstream")))
        # after the escalated cooldown expires a new probe is allowed again
        time.sleep(4.5)
        st, body, hdrs, dt = chat(stream=True)
        check("T18e2 probe re-allowed after escalated cooldown expiry",
              hits(19091) == 1 and hdrs.get("x-failover-upstream") == "mock-c",
              "hits_a=%s up=%s" % (hits(19091), hdrs.get("x-failover-upstream")))
        for p in (19091, 19092):
            set_scen(p, "healthy")

        # ---------- T19 cross-protocol: openai primary dies, anthropic backup serves ----------
        gw = restart_gw(gw)
        set_scen(19091, "stall")
        set_scen(19092, "err503")
        set_scen(19093, "healthy")
        st, body, hdrs, dt = chat(stream=True)
        check("T19a failover chain a(stall)+b(503) -> anthropic c",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-c",
              "st=%s up=%s" % (st, hdrs.get("x-failover-upstream")))
        check("T19b anthropic stream converted to OpenAI SSE",
              '"chat.completion.chunk"' in body and sse_concat(body) == "mock-c-ok" and "data: [DONE]" in body,
              body[:200])
        check("T19c upstream model name echoed in frames (upstream-echo semantics)",
              '"model": "claude-c"' in body or '"model":"claude-c"' in body, body[:200])
        st, body, hdrs, dt = chat(stream=False)
        check("T19d anthropic nonstream converted to OpenAI json",
              st == 200 and '"chat.completion"' in body and "mock-c-ok" in body,
              body[:200])
        check("T19e anthropic hit on /v1/messages shape", hits(19093) >= 2, "hits_c=%s" % hits(19093))
        set_scen(19091, "healthy")
        set_scen(19092, "healthy")

        # ---------- T20 activity does not extend window (silence semantics check) ----------
        # note: gateway treats the window as a hard per-hop budget — role frames don't reset it
        gw = restart_gw(gw)
        set_scen(19091, "role_then_stall")
        st, body, hdrs, dt = chat(stream=True)
        check("T20 activity frame does NOT extend the per-hop window",
              hdrs.get("x-failover-upstream") == "mock-b" and dt < WIN + 2.5,
              "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        set_scen(19091, "healthy")

        # ---------- T22 post-commit silence watchdog ----------
        gw = restart_gw(gw)
        set_scen(19091, "commit_then_stall")
        reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True, timeout=12)
        check("T22a watchdog cuts post-commit-stalled stream promptly",
              st == 200 and dt < 8.0, "st=%s dt=%.2f" % (st, dt))
        check("T22b committed content reached client", sse_concat(body) == "mock-a-ok",
              sse_concat(body))
        check("T22c late post-stall content never arrives", "-late" not in body, body[-100:])
        check("T22d no replay to mock-b", hits(19092) == 0 and "mock-b" not in body,
              "hits_b=%s" % hits(19092))
        # ---------- T23 post-commit activity resets watchdog ----------
        gw = restart_gw(gw)
        set_scen(19091, "commit_trickle")
        st, body, hdrs, dt = chat(stream=True, timeout=12)
        check("T23 active frames reset watchdog, stream completes",
              st == 200 and sse_concat(body) == "mock-a-ok" + "-tail" and "data: [DONE]" in body,
              "st=%s text=%r dt=%.2f" % (st, sse_concat(body), dt))
        set_scen(19091, "healthy")

        # ---------- T24 Retry-After honored on 429 ----------
        gw = restart_gw(gw)
        set_scen(19091, "err429ra")
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True)
        # Retry-After: 2 → first retry waits ~2s (vs 0.8s default), then second 429 → failover
        check("T24a Retry-After honored: first retry delayed ~2s",
              st == 200 and 1.8 < dt < 6.5, "st=%s dt=%.2f" % (st, dt))
        check("T24b retries hit same upstream before failover",
              hits(19091) >= 2 and hdrs.get("x-failover-upstream") == "mock-b",
              "hits_a=%s up=%s" % (hits(19091), hdrs.get("x-failover-upstream")))
        set_scen(19091, "healthy")

        # ---------- T25 singleflight revalidation after cooldown ----------
        gw = restart_gw(gw)
        # kill the primary with a window-slow stall: first request cools it
        set_scen(19091, "stall")
        st, body, hdrs, dt = chat(stream=True)
        assert hdrs.get("x-failover-upstream") == "mock-b"
        time.sleep(4.4)  # cooldown expires
        # fire concurrent requests; only ONE should be admitted to revalidate mock-a
        import threading
        results = []
        reset_hits(19091)
        def worker():
            results.append(chat(stream=True))
        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads: t.start()
        for t in threads: t.join()
        a_hits = hits(19091)
        check("T25 singleflight revalidation: 4 concurrent requests, <=2 probes hit dead primary",
              a_hits <= 2, "hits_a=%s" % a_hits)
        check("T25b all concurrent requests still delivered",
              all(r[0] == 200 for r in results), [r[0] for r in results])
        set_scen(19091, "healthy")

        # ---------- T21 metrics & models endpoints ----------
        c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=4)
        c.request("GET", "/metrics", headers={"Authorization": "Bearer " + KEY})
        r = c.getresponse()
        mtxt = r.read().decode()
        c.close()
        check("T21a /metrics exposes hop outcomes",
              "failover_hops_total" in mtxt and "failover_requests_total" in mtxt, mtxt[:160])
        c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=4)
        c.request("GET", "/v1/models", headers={"Authorization": "Bearer " + KEY})
        r = c.getresponse()
        models = r.read().decode()
        c.close()
        check("T21b /v1/models lists configured models",
              "test-model" in models and "cr-model" in models, models[:200])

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
    print("\n== %d checks, %d failed ==" % (len(RESULTS), len(fails)))
    for name, _, detail in fails:
        print("FAIL:", name, "--", detail)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
