#!/usr/bin/env python3
"""The verdict matrix: every frame type an upstream can emit before real
content, tested against the rule — only USER-VISIBLE output commits a hop.

Legend for expectations:
  SWITCH   = hop must be abandoned, backup takes over, zero leakage
  COMMIT   = hop commits, upstream owns the response
"""
import http.client, json, os, subprocess, sys, time

BASE = "/home/ubuntu/tmp/fgw-test"
KEY = "test-master-key"
WIN = 3.0

RESULTS = []
def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond)))
    print(("PASS " if cond else "FAIL ") + name + ("  -- " + str(detail) if detail and not cond else ""), flush=True)

def spawn_mock(tag, port, scen):
    env = dict(os.environ, MOCK_PORT=str(port), MOCK_NAME="mock-"+tag, MOCK_KIND="openai", MOCK_SCENARIO=scen)
    log = open(os.path.join(BASE, "mx-mock.log"), "ab", buffering=0)
    return subprocess.Popen(["python3", os.path.join(BASE, "mock_upstream.py")], stdout=log, stderr=subprocess.STDOUT, env=env)

def ctl(port, path):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
    c.request("GET", path); r = c.getresponse(); d = r.read(); c.close()

def spawn_gw():
    log = open(os.path.join(BASE, "mx-gw.log"), "ab", buffering=0)
    return subprocess.Popen([os.path.join(BASE, "failoverd"), "-config", os.path.join(BASE, "config.yaml")],
                            stdout=log, stderr=subprocess.STDOUT)

def wait_port(port, timeout=8):
    import socket
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            c = socket.create_connection(("127.0.0.1", port), timeout=1); c.close()
            return True
        except OSError:
            time.sleep(0.15)
    return False

def restart_gw(gw):
    gw.terminate()
    try: gw.wait(3)
    except Exception: gw.kill()
    g = spawn_gw()
    assert wait_port(19090)
    return g

def chat(timeout=15):
    body = json.dumps({"model": "test-model", "stream": True,
                       "messages": [{"role": "user", "content": "matrix-%f" % time.time()}]})
    c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=timeout)
    t0 = time.time()
    c.request("POST", "/v1/chat/completions", body=body,
              headers={"Content-Type": "application/json", "Authorization": "Bearer " + KEY})
    r = c.getresponse(); data = r.read()
    hdrs = {k.lower(): v for k, v in r.getheaders()}
    c.close()
    return r.status, data.decode(errors="replace"), hdrs, time.time() - t0

# (name, matrix sequence, expect_switch, expect_committed_content, note)
CASES = [
    ("role frame only then silence",      "role",                              True,  False, "the PR #95 killer"),
    ("reasoning frame then silence",      "reasoning",                         True,  False, "invisible thinking ≠ output"),
    ("empty delta then silence",          "emptydelta",                        True,  False, ""),
    ("SSE comment heartbeat then silence","comment",                           True,  False, "classic keepalive"),
    ("ping event then silence",           "ping",                              True,  False, ""),
    ("whitespace-only content",           "whitespace",                        True,  False, "invisible bytes are not output"),
    ("finish_reason:null then silence",   "finishnull",                        True,  False, ""),
    ("finish_reason:stop, no content",    "finishstop",                        True,  False, "finished but empty = empty delivery"),
    ("heartbeat storm then silence",      "role,ping,reasoning,comment,emptydelta", True, False, "all noise combined"),
    ("noise THEN real content",           "role,ping,reasoning,content,done",  False, True,  "noise first is fine — content commits"),
    ("tool call commits",                 "role,toolcall",                     False, True,  "tool calls are effective output"),
    ("content immediately",               "content,done",                      False, True,  "baseline"),
]

pa = spawn_mock("a", 19091, "healthy")
pb = spawn_mock("b", 19092, "healthy")
pc = spawn_mock("c", 19093, "healthy")
for port in (19091, 19092, 19093):
    assert wait_port(port)
gw = spawn_gw()
assert wait_port(19090)
print("== verdict matrix harness up ==", flush=True)

try:
    for name, seq, expect_switch, expect_content, note in CASES:
        gw = restart_gw(gw)
        ctl(19091, "/control/scenario?value=matrix:" + seq)
        ctl(19091, "/control/stall?seconds=6")
        st, body, hdrs, dt = chat()
        up = hdrs.get("x-failover-upstream")
        switched = up in ("mock-b", "mock-c")
        committed_content = "mock-a-visible" in body or '"tool_calls"' in body
        leaked_noise = False
        if switched:
            # when switched, NONE of alpha's frames may appear in the client stream
            leaked_noise = "thinking hard" in body or "keepalive" in body
        ok_switch = (switched == expect_switch)
        ok_content = (committed_content == expect_content) if not expect_switch else True
        ok_leak = not leaked_noise
        check("MX %-42s switch=%s content=%s" % (name, "Y" if switched else "N", "Y" if committed_content else "N"),
              ok_switch and ok_content and ok_leak,
              "up=%s switch_ok=%s content_ok=%s leak=%s body=%.80s" % (up, ok_switch, ok_content, leaked_noise, body))
        if expect_switch:
            check("MX+ %-41s switched fast (window not stretched by noise)" % name,
                  dt < WIN + 2.5, "dt=%.2f" % dt)
    # non-streaming truth: whitespace-only JSON content must also fail
    gw = restart_gw(gw)
    ctl(19091, "/control/scenario?value=empty_json")
    body_ns = json.dumps({"model": "test-model", "stream": False,
                          "messages": [{"role": "user", "content": "ns"}]})
    c = http.client.HTTPConnection("127.0.0.1", 19090, timeout=12)
    t0 = time.time()
    c.request("POST", "/v1/chat/completions", body=body_ns,
              headers={"Content-Type": "application/json", "Authorization": "Bearer " + KEY})
    r = c.getresponse(); data = r.read().decode()
    hdrs = {k.lower(): v for k, v in r.getheaders()}
    c.close()
    check("MX nonstream empty/whitespace json → switch",
          hdrs.get("x-failover-upstream") == "mock-b",
          "up=%s" % hdrs.get("x-failover-upstream"))
    ctl(19091, "/control/scenario?value=healthy")
finally:
    for p in (pa, pb, pc):
        try: p.terminate()
        except Exception: pass
    try: gw.terminate()
    except Exception: pass

fails = [r for r in RESULTS if not r[1]]
print("\n== verdict matrix: %d checks, %d failed ==" % (len(RESULTS), len(fails)))
for n, _ in fails:
    print("FAIL:", n)
sys.exit(1 if fails else 0)
