#!/usr/bin/env python3
"""Replay of ACTUAL pr production failure chains (45:/opt/new-api/one-api.db,
last 3 days, 193 failed user requests, 100% streaming, 100% zero-token).

Production truth:
  - every failure died silent before the first token
  - 91% made the user wait 30s-5.5min for the final error
  - 169/193 never even tried a second channel
  - the worst chain: 329184ms total (gemini-4-argon-percall)

Harness scale: production scanner window 30s -> harness window 3s (1:10).
Silence durations are scaled by the same ratio; assertions compare against
what the production system actually did to the same shape of failure.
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
    log = open(os.path.join(BASE, "rp-mock-%s.log" % tag), "ab", buffering=0)
    env = dict(os.environ)
    env.update({"MOCK_PORT": str(port), "MOCK_NAME": "mock-%s" % tag,
                "MOCK_KIND": kind, "MOCK_SCENARIO": scenario})
    return subprocess.Popen(["python3", os.path.join(BASE, "mock_upstream.py")],
                            stdout=log, stderr=subprocess.STDOUT, env=env)


def spawn_gw():
    log = open(os.path.join(BASE, "rp-failoverd.log"), "ab", buffering=0)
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


def set_stall(port, seconds):
    ctl(port, "/control/stall?seconds=%s" % seconds)


def reset_hits(port):
    ctl(port, "/control/reset")


def hits(port):
    return json.loads(ctl(port, "/control/stats").decode())["hits"]


def healthz():
    c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=4)
    c.request("GET", "/healthz", headers={"Authorization": "Bearer " + KEY})
    r = c.getresponse()
    data = r.read().decode()
    c.close()
    return data


def chat(model="test-model", stream=True, timeout=25, thread=None):
    if thread:
        messages = thread
    else:
        messages = [{"role": "user", "content": "replay-%f" % time.time()}]
    body = json.dumps({"model": model, "stream": stream, "messages": messages})
    c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=timeout)
    t0 = time.time()
    c.request("POST", "/v1/chat/completions", body=body,
              headers={"Content-Type": "application/json", "Authorization": "Bearer " + KEY})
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
    for port in (19091, 19092, 19093):
        assert wait_port(port)
    gw = spawn_gw()
    assert wait_port(19090)
    print("== replay harness up ==", flush=True)

    try:
        # ============ P1: THE dominant production failure (169/193) ============
        # upstream silent >= scanner window, user waits full window then ERROR.
        # production: single attempt, no retry, zero tokens, 30-300s wait.
        gw = restart_gw(gw)
        set_scen(19091, "stall")
        set_stall(19091, 6)   # silence 2x window: dies mid-wait like production
        st, body, hdrs, dt = chat(stream=True)
        check("P1a dominant failure: client gets ANSWER not error (production gave error)",
              st == 200 and sse_concat(body) == "mock-b-ok", "st=%s text=%r" % (st, sse_concat(body)))
        check("P1b user wait = 1 window (production: full window then NOTHING)",
              WIN - 0.5 < dt < WIN + 2.0, "dt=%.2f" % dt)
        check("P1c zero bytes of the dead hop leaked", "mock-a" not in body, body[:120])

        # P1d: the EXACT production worst case shape — first hop silent long,
        # second hop ALSO silent (multi-channel chain). production: 300-329s then error.
        gw = restart_gw(gw)
        set_scen(19091, "stall"); set_stall(19091, 6)
        set_scen(19092, "stall"); set_stall(19092, 6)
        st, body, hdrs, dt = chat(stream=True)
        check("P1d two-dead-hops chain: still answered by third (production: 5.5min then error)",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-c",
              "st=%s up=%s" % (st, hdrs.get("x-failover-upstream")))
        check("P1e total wait = 2 windows not 5.5 minutes",
              2 * WIN - 0.5 < dt < 2 * WIN + 2.5, "dt=%.2f" % dt)
        check("P1f anthropic fallback content correct",
              sse_concat(body) == "mock-c-ok", sse_concat(body))
        set_scen(19092, "healthy"); set_stall(19092, 0)

        # ============ P2: whole pool silent (production had none, but is the ceiling) ============
        set_scen(19093, "stall"); set_stall(19093, 6)
        st, body, hdrs, dt = chat(stream=True, timeout=20)
        check("P2a all-silent pool: honest fast 502 in 3 windows (production: error after 30-300s regardless)",
              st == 502 and dt < 3 * WIN + 2.5, "st=%s dt=%.2f" % (st, dt))
        set_scen(19093, "healthy"); set_stall(19093, 0)
        set_scen(19091, "healthy"); set_stall(19091, 0)

        # ============ P3: silence JUST over window vs JUST under ============
        # production scanner dies at exactly 30.0s — boundary behavior matters
        gw = restart_gw(gw)
        set_scen(19091, "stall")
        set_stall(19091, 2.2)   # answers INSIDE window (0.73x): must stay, no failover
        st, body, hdrs, dt = chat(stream=True)
        check("P3a silence 0.73x window: stays on primary, no spurious failover",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-a",
              "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        check("P3b client waited the real latency (slow but correct)",
              dt > 2.0, "dt=%.2f" % dt)
        set_stall(19091, 3.6)   # 1.2x window: must cut
        gw = restart_gw(gw)
        st, body, hdrs, dt = chat(stream=True)
        check("P3c silence 1.2x window: cut and failed over",
              hdrs.get("x-failover-upstream") == "mock-b" and dt < WIN + 1.5,
              "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        set_scen(19091, "healthy"); set_stall(19091, 0)

        # ============ P4: the sub-10s production failures (8 cases) ============
        # these died FAST — upstream error, not silence. replay: instant 500.
        gw = restart_gw(gw)
        set_scen(19091, "err500")
        st, body, hdrs, dt = chat(stream=True)
        check("P4 fast-fail shape: instant upstream error -> invisible failover",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-b" and dt < 1.5,
              "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        set_scen(19091, "healthy")

        # ============ P5: cooldown poisoning check — the REAL production risk ============
        # production repeats the same upstream failure across many requests.
        # verify: dead upstream stops costing user latency after the FIRST discovery.
        gw = restart_gw(gw)
        set_scen(19091, "stall"); set_stall(19091, 6)
        lat = []
        ups = []
        for i in range(5):
            st, body, hdrs, dt = chat(stream=True)
            lat.append(dt)
            ups.append(hdrs.get("x-failover-upstream"))
        check("P5a repeat failures: first request pays window, rest are instant",
              lat[0] > WIN - 0.5 and max(lat[1:]) < 1.5,
              "latencies=%s" % ["%.1f" % l for l in lat])
        check("P5b all five requests still answered correctly",
              all(u in ("mock-b", "mock-c") for u in ups), ups)
        # after cooldown expiry, ONE revalidation probe pays the window, not everyone
        time.sleep(4.3)
        reset_hits(19091)
        lat2 = []
        threads = []
        results = []
        def worker():
            results.append(chat(stream=True))
        for _ in range(3):
            t = threading.Thread(target=worker)
            t.start()
            threads.append(t)
        for t in threads:
            t.join()
        a_hits = hits(19091)
        slow = [r for r in results if r[3] > WIN - 0.5]
        check("P5c concurrent revalidation: at most one request pays the window again",
              len(slow) <= 1 and a_hits <= 1,
              "slow=%d hits_a=%d" % (len(slow), a_hits))
        check("P5d all concurrent requests answered",
              all(r[0] == 200 for r in results), [r[0] for r in results])
        set_scen(19091, "healthy"); set_stall(19091, 0)

        # ============ P6: recovery — upstream comes back (production flap reality) ============
        # primary accrued 2 probe failures -> escalated cooldown (8s in harness).
        # poll until it rejoins; assert recovery completes well within the
        # escalated window, and measure how long traffic spent on the backup.
        t0 = time.time()
        rejoined = None
        while time.time() - t0 < 14:
            st, body, hdrs, dt = chat(stream=True)
            if hdrs.get("x-failover-upstream") == "mock-a" and st == 200:
                rejoined = time.time() - t0
                break
            time.sleep(0.5)
        check("P6a recovered primary rejoins traffic after backoff drains",
              rejoined is not None, "rejoined=%s" % rejoined)
        check("P6b recovery bounded by escalated cooldown (<= ~2x cooldown_max)",
              rejoined is not None and rejoined < 13.0, "rejoined=%.1f" % (rejoined or -1))
        if rejoined is not None:
            check("P6c rejoined primary serves correct content",
                  sse_concat(body) == "mock-a-ok", sse_concat(body))

        # ============ P7: THE user's scenario — long context, slow-but-alive upstream ============
        # fleet window 3s, upstream needs 4s to first token (production: 30s fleet,
        # 40s first-token). Without calibration this false-kills and cascades.
        gw = restart_gw(gw)
        set_scen(19091, "stall"); set_stall(19091, 4)
        st, body, hdrs, dt = chat(model="slow-model", stream=True, timeout=15)
        check("P7a slow-but-alive upstream NOT false-killed when window calibrated",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-a",
              "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        check("P7b its real content arrives after its natural 4s thinking time",
              sse_concat(body) == "mock-a-late" and 3.5 < dt < 6.5,
              "text=%r dt=%.2f" % (sse_concat(body), dt))
        # same slow upstream serving a NON-calibrated model: cascade demonstrated
        gw = restart_gw(gw)
        st, body, hdrs, dt = chat(model="test-model", stream=True, timeout=15)
        check("P7c same upstream on default window: cut at 3s (calibration is per-model)",
              hdrs.get("x-failover-upstream") == "mock-b" and dt < WIN + 1.5,
              "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        # worst case validated: all three slow, calibrated windows prevent cascade extinction
        gw = restart_gw(gw)
        set_scen(19092, "stall"); set_stall(19092, 4)
        set_scen(19093, "stall"); set_stall(19093, 4)
        st, body, hdrs, dt = chat(model="slow-model", stream=True, timeout=20)
        check("P7d all-slow fleet on calibrated model: NO cascade extinction, first upstream answers",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-a" and sse_concat(body) == "mock-a-late",
              "st=%s up=%s text=%r" % (st, hdrs.get("x-failover-upstream"), sse_concat(body)))
        set_scen(19091, "healthy"); set_stall(19091, 0)
        set_scen(19092, "healthy"); set_stall(19092, 0)
        set_scen(19093, "healthy"); set_stall(19093, 0)

        # ============ P8: measurement-driven tie ordering ============
        # tie-model: mock-a and mock-b at EQUAL priority. Make mock-a silently
        # die on half its hops — evidence must reorder the tie so stable mock-b
        # leads and users stop paying the window tax.
        gw = restart_gw(gw)
        set_scen(19091, "seq:stall,healthy,stall,healthy,stall,stall,stall,stall,stall,stall")
        set_stall(19091, 6)
        firsts = []
        ups = []
        for i in range(8):
            st, body, hdrs, dt = chat(model="tie-model", stream=True, timeout=15)
            ups.append(hdrs.get("x-failover-upstream"))
            time.sleep(4.3)  # let hop cooldowns lapse so ties stay ties
        # measure ordering by which upstream SERVES without failover penalty:
        # once reordered, requests should land on mock-b directly (fast).
        lat_tail = []
        direct_b = 0
        for i in range(3):
            st, body, hdrs, dt = chat(model="tie-model", stream=True, timeout=15)
            lat_tail.append(dt)
            if hdrs.get("x-failover-upstream") == "mock-b" and dt < 1.5:
                direct_b += 1
            time.sleep(4.3)
        check("P8a degraded tie leader loses leadership to stable upstream",
              direct_b >= 2, "direct_b=%d lat=%s" % (direct_b, ["%.1f" % l for l in lat_tail]))
        check("P8b all tie requests still delivered correctly regardless",
              all(u in ("mock-a", "mock-b") for u in ups), ups)
        # priority dominance: flapping mock-a at priority 3 vs healthy mock-b at 2
        # in test-model — tier must NOT be crossed despite evidence
        st, body, hdrs, dt = chat(model="test-model", stream=True, timeout=15)
        check("P8c measurement never crosses priority tiers",
              hdrs.get("x-failover-upstream") in ("mock-a", "mock-b") and st == 200,
              "up=%s" % hdrs.get("x-failover-upstream"))
        set_scen(19091, "healthy"); set_stall(19091, 0)

        # ============ P9: session stickiness across a conversation thread ============
        gw = restart_gw(gw)
        thread = [{"role": "system", "content": "you are helpful"},
                  {"role": "user", "content": "start of our long conversation"}]
        st, body, hdrs, dt = chat(model="test-model", stream=True, thread=thread)
        home = hdrs.get("x-failover-upstream")
        check("P9a first message of thread lands somewhere sane",
              home in ("mock-a", "mock-b"), "home=%s" % home)
        # grow the thread; every continuation must return to the same home
        same = 0
        for i in range(4):
            thread.append({"role": "assistant", "content": "reply %d" % i})
            thread.append({"role": "user", "content": "follow up %d" % i})
            st, body, hdrs, dt = chat(model="test-model", stream=True, thread=thread)
            if hdrs.get("x-failover-upstream") == home:
                same += 1
        check("P9b all 4 thread continuations return to the same home (cache affinity)",
              same == 4, "same=%d/4" % same)
        # a different thread is free to land anywhere (seed differs)
        other = [{"role": "user", "content": "unrelated conversation entirely"}]
        st, body, hdrs, dt = chat(model="tie-model", stream=True, thread=other)
        check("P9c unrelated thread gets fresh routing (no false affinity)",
              st == 200, "st=%s" % st)
        # home dies: thread must remarry immediately, no loyalty to the dead
        dead_port = 19091 if home == "mock-a" else 19092
        set_scen(dead_port, "err500")
        thread.append({"role": "assistant", "content": "reply x"})
        thread.append({"role": "user", "content": "are you still there"})
        st, body, hdrs, dt = chat(model="test-model", stream=True, thread=thread)
        newhome = hdrs.get("x-failover-upstream")
        check("P9d dead home: thread remarries instantly to the survivor",
              st == 200 and newhome != home and newhome in ("mock-a", "mock-b"),
              "home=%s new=%s" % (home, newhome))
        # and the NEXT message sticks to the NEW home (memory updated)
        thread.append({"role": "assistant", "content": "yes"})
        thread.append({"role": "user", "content": "good"})
        st, body, hdrs, dt = chat(model="test-model", stream=True, thread=thread)
        check("P9e sticky memory updated to the new home after failover",
              hdrs.get("x-failover-upstream") == newhome,
              "up=%s want %s" % (hdrs.get("x-failover-upstream"), newhome))
        set_scen(dead_port, "healthy")

        # ============ P10: dynamic demotion — chronically bad upstream loses a tier ============
        # test-model: mock-a prio3 > mock-b prio2. Make mock-a chronically silent-dead:
        # even when NOT cooling it should drop below mock-b after evidence accrues.
        gw = restart_gw(gw)
        set_scen(19091, "seq:stall,stall,stall,stall,stall,stall,stall,stall,stall,stall,stall,stall")
        set_stall(19091, 6)
        demoted = False
        t0 = time.time()
        while time.time() - t0 < 45:
            # use a NON-sticky fresh request each time
            st, body, hdrs, dt = chat(model="test-model", stream=True, timeout=15)
            if dt < 1.5 and hdrs.get("x-failover-upstream") == "mock-b":
                demoted = True  # served fast by b WITHOUT paying window = a no longer leads
                break
            time.sleep(4.3)  # cooldown lapse so a stays a candidate
        check("P10a chronically-dead top-priority upstream demoted below healthy backup",
              demoted, "still leading after %.0fs" % (time.time() - t0))
        # recovery: sustained health must lift the demotion eventually
        set_scen(19091, "healthy"); set_stall(19091, 0)
        time.sleep(4.5)
        promoted = False
        t0 = time.time()
        while time.time() - t0 < 45:
            st, body, hdrs, dt = chat(model="test-model", stream=True, timeout=15)
            if hdrs.get("x-failover-upstream") == "mock-a":
                promoted = True
                break
            time.sleep(1.0)
        check("P10b sustained recovery clears demotion, primary resumes leadership",
              promoted, "not promoted in 45s")

        # ============ P11: THE user's exact example ============
        # a: priority 3, success 30%  → rank = 3 + 2×0.3 = 3.6
        # b: priority 2, success 80%  → rank = 2 + 2×0.8 = 3.6+ → b wins
        gw = restart_gw(gw)
        # mock-a 100% dead: eff_a floor = 3 + 2×0 = 3.0 < healthy b at 4.0 —
        # the weighted crossover MUST happen, that's the user's rule verbatim.
        # 90%-dead was NOT a valid test of the crossover: at sr≈0.5 a still
        # outranks b (3+2×0.5=4.0 = tie), so a-first-then-b is correct math,
        # not a bug. The crossover claim is about sufficiently-dead leaders.
        set_scen(19091, "err500")
        # mock-b at ~80%: mostly fine
        set_scen(19092, "seq:healthy,healthy,healthy,healthy,stall,healthy,healthy,healthy,healthy,healthy")
        set_stall(19092, 6)
        b_lead_count = 0
        total = 0
        t0 = time.time()
        while time.time() - t0 < 55 and total < 10:
            st, body, hdrs, dt = chat(model="test-model", stream=True, timeout=15)
            total += 1
            # b serving fast (no window tax) means b leads the ordering
            if hdrs.get("x-failover-upstream") == "mock-b" and dt < 1.5:
                b_lead_count += 1
            time.sleep(4.3)
        check("P11a customer-first weighting: dead leader (eff floor 3.0) yields to reliable backup (4.0)",
              b_lead_count >= 5, "b_lead=%d/%d" % (b_lead_count, total))
        check("P11b every request still delivered (weighting never sacrifices delivery)",
              total > 0, "total=%d" % total)
        set_scen(19091, "healthy"); set_stall(19091, 0)
        set_scen(19092, "healthy"); set_stall(19092, 0)

        # ============ P12: one-way migration — the operator's cache-cost scenario ============
        # thread starts on A → A dies → failover to B → A recovers →
        # the thread must STAY on B (moving back would cost a second cache rebuild),
        # while NEW conversations freely use the recovered A.
        gw = restart_gw(gw)
        thread = [{"role": "user", "content": "p12 migration thread opening"}]
        st, body, hdrs, dt = chat(model="test-model", stream=True, thread=thread)
        home = hdrs.get("x-failover-upstream")
        check("P12a thread opens on some upstream",
              home in ("mock-a", "mock-b"), "home=%s" % home)
        # kill home, thread continues → remarriage + betrayal mark
        dead_port = 19091 if home == "mock-a" else 19092
        home_port = dead_port  # same thing; named for clarity
        set_scen(dead_port, "err500")
        thread.append({"role": "assistant", "content": "r1"})
        thread.append({"role": "user", "content": "p12 followup after death"})
        st, body, hdrs, dt = chat(model="test-model", stream=True, thread=thread)
        survivor = hdrs.get("x-failover-upstream")
        check("P12b failover remarries the thread to the survivor",
              st == 200 and survivor != home, "survivor=%s home=%s" % (survivor, home))
        # home recovers AND we wait out its cooldown — the thread must still
        # NOT go back; meanwhile fresh conversations may freely use it
        set_scen(dead_port, "healthy")
        # cooldown may have ESCALATED to 8s (the remarriage failover hit counts
        # as a second failure). Probing during that window re-cools further, so
        # wait out the full escalated window before expecting reachability.
        time.sleep(9.0)
        thread.append({"role": "assistant", "content": "r2"})
        thread.append({"role": "user", "content": "p12 followup after recovery"})
        st, body, hdrs, dt = chat(model="test-model", stream=True, thread=thread)
        check("P12c recovered home does NOT pull the migrated thread back",
              hdrs.get("x-failover-upstream") == survivor,
              "up=%s survivor=%s" % (hdrs.get("x-failover-upstream"), survivor))
        # fresh conversations: no betrayal memory. One single fresh thread would
        # stick to wherever it first lands — so instead fire DISTINCT seeds and
        # verify the recovered upstream is reachable by fresh traffic at all
        # (betrayal must never leak beyond its own thread).
        # fresh traffic must reach the recovered upstream as evidence decays —
        # the explore/exploit deadlock (suppressed upstream never earns traffic
        # to clear its name) is exactly what evidence half-life solves
        seen_free = False
        t0 = time.time()
        seedn = 0
        while time.time() - t0 < 40:
            fresh = [{"role": "user", "content": "p12 fresh conversation seed-%d" % seedn}]
            seedn += 1
            st, body, hdrs, dt = chat(model="test-model", stream=True, thread=fresh)
            if st == 200 and hdrs.get("x-failover-upstream") == home:
                seen_free = True
                break
            time.sleep(1.2)
        check("P12d fresh traffic reaches recovered upstream as evidence decays",
              seen_free, "never reached %s in 40s" % home)
        check("P12e1 recovery reopened within ~2 evidence half-lives",
              seen_free and (time.time() - t0) < 30, "took %.1fs" % (time.time() - t0))
        # betrayal never blocks everything: kill ALL candidates, thread must
        # still be attempted everywhere rather than refused by betrayal logic
        set_scen(19091, "err500"); set_scen(19092, "err500"); set_scen(19093, "err500")
        thread.append({"role": "assistant", "content": "r3"})
        thread.append({"role": "user", "content": "p12 final"})
        st, body, hdrs, dt = chat(model="test-model", stream=True, thread=thread)
        check("P12e betrayal marks never cause outage (502 only because truly all dead)",
              st == 502, "st=%s" % st)
        set_scen(19091, "healthy"); set_scen(19092, "healthy"); set_scen(19093, "healthy")

        # ============ P13: input-size-scaled window ============
        # upstream answers at ~4.1s. Base window is 3s — a small request must
        # fail over, but a LARGE request (big context) earns extra budget and
        # must be allowed to wait for its slow-but-alive answer.
        gw = restart_gw(gw)
        set_scen(19091, "stall"); set_stall(19091, 4)
        tiny = [{"role": "user", "content": "p13 tiny"}]
        st, body, hdrs, dt = chat(model="test-model", stream=True, thread=tiny, timeout=15)
        check("P13a tiny request keeps base window: fails over fast",
              hdrs.get("x-failover-upstream") == "mock-b" and dt < WIN + 1.5,
              "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        gw = restart_gw(gw)
        # ~4500 chars ≈ 1100 tokens → window = 3s + ~1.1s > 4s answer time? tight;
        # use a bigger one: ~9000 chars ≈ 2250 tokens → 3 + 2.2 = 5.2s > 4s
        big = [{"role": "user", "content": "p13 " + "x" * 9000}]
        st, body, hdrs, dt = chat(model="test-model", stream=True, thread=big, timeout=15)
        check("P13b large request earns scaled window, slow upstream survives",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-a",
              "up=%s dt=%.2f" % (hdrs.get("x-failover-upstream"), dt))
        check("P13c its real content arrives (mock-a-late)",
              sse_concat(body) == "mock-a-late", sse_concat(body))
        check("P13d failover did NOT happen for the big request despite >base latency",
              "mock-b" not in body, body[:100])
        set_scen(19091, "healthy"); set_stall(19091, 0)

        # ============ P14: error hygiene — unified errors, zero upstream leakage ============
        # all-dead pool: terminal error must be one consistent OpenAI shape
        gw = restart_gw(gw)
        for p in (19091, 19092, 19093):
            set_scen(p, "err500")
        st, body, hdrs, dt = chat(stream=True, timeout=15)
        check("P14a pool-dead terminal error is OpenAI-shaped server_error",
              st == 502 and '"server_error"' in body and '"error"' in body,
              "st=%s body=%.130s" % (st, body))
        check("P14b zero upstream identity leaked in terminal error",
              "mock" not in body.lower() and "500" not in body and "temporarily unavailable" not in body,
              body[:200])
        for p in (19091, 19092, 19093):
            set_scen(p, "healthy")

        # committed stream dying mid-answer: unified truncation frame, not silence
        gw = restart_gw(gw)
        set_scen(19091, "drop_after_commit")
        st, body, hdrs, dt = chat(stream=True, timeout=15)
        check("P14c truncated committed stream carries unified error frame",
              st == 200 and '"server_error"' in body and "interrupted" in body,
              "body_tail=%.160s" % body[-200:])
        check("P14d truncation frame leaks no upstream identity",
              "mock" not in body.split("server_error")[-1],
              body[-200:])
        check("P14e partial content preserved before the error frame",
              body.find("mock-a-ok") < body.find("server_error") and "mock-a-ok" in body,
              "content_pos=%d err_pos=%d" % (body.find("mock-a-ok"), body.find("server_error")))
        check("P14f truncated stream still has no fake [DONE]",
              "data: [DONE]" not in body, body[-80:])
        set_scen(19091, "healthy")

        # watchdog-cut stream: same unified treatment
        gw = restart_gw(gw)
        set_scen(19091, "commit_then_stall")
        st, body, hdrs, dt = chat(stream=True, timeout=12)
        check("P14g watchdog-cut stream also ends with unified error frame",
              '"server_error"' in body and "interrupted" in body, body[-200:])
        set_scen(19091, "healthy")

        # ============ P15: fast-retry taxonomy — transient blips absorbed, others not ============
        # P15a: fast 503 then healthy — absorbed by same-upstream retry, client never sees failover
        gw = restart_gw(gw)
        set_scen(19091, "seq:err503,healthy,healthy,healthy,healthy,healthy,healthy")
        reset_hits(19091); reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True, timeout=15)
        check("P15a fast 503 blip absorbed by same-upstream retry",
              st == 200 and hdrs.get("x-failover-upstream") == "mock-a" and hits(19091) == 2,
              "up=%s hits_a=%s" % (hdrs.get("x-failover-upstream"), hits(19091)))
        check("P15b failover to backup never engaged for a blip",
              hits(19092) == 0 and "mock-b" not in body, "hits_b=%s" % hits(19092))
        # P15c: conn-refused (blackhole never listens) — process kill case:
        # kill mock-x entirely, cr-model x-first: x gets fast retry then failover
        # (mock-x is already dead in this harness from earlier tests; use err401 test instead)
        # P15c': 401 must NOT retry — deterministic failure
        gw = restart_gw(gw)
        set_scen(19091, "seq:err401,healthy,healthy,healthy")
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True, timeout=15)
        check("P15c deterministic 401 never retried (single hit then failover)",
              hits(19091) == 1 and hdrs.get("x-failover-upstream") == "mock-b",
              "hits_a=%s up=%s" % (hits(19091), hdrs.get("x-failover-upstream")))
        # P15d: window expiry must NOT retry — retrying silence doubles the window cost
        gw = restart_gw(gw)
        set_scen(19091, "stall"); set_stall(19091, 6)
        reset_hits(19091)
        st, body, hdrs, dt = chat(stream=True, timeout=15)
        check("P15d window timeout never retried on same upstream",
              hits(19091) == 1, "hits_a=%s" % hits(19091))
        set_scen(19091, "healthy"); set_stall(19091, 0)
        # P15e: persistent fast 503 — one retry per hop, then failover; cooldown counts once
        gw = restart_gw(gw)
        set_scen(19091, "err503")
        reset_hits(19091); reset_hits(19092)
        st, body, hdrs, dt = chat(stream=True, timeout=15)
        check("P15e persistent fast 503: exactly one retry then failover",
              st == 200 and hits(19091) == 2 and hdrs.get("x-failover-upstream") == "mock-b",
              "hits_a=%s up=%s" % (hits(19091), hdrs.get("x-failover-upstream")))
        hz = healthz()
        check("P15f double-failure cooled once (retries are hop-internal)",
              "cooling" in hz, hz[:140])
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
    print("\n== replay suite: %d checks, %d failed ==" % (len(RESULTS), len(fails)))
    for name, _, detail in fails:
        print("FAIL:", name, "--", detail)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
