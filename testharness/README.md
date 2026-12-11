# testharness — end-to-end verification suite

End-to-end proof harness: three scriptable mock upstreams (OpenAI×2 +
Anthropic×1 personas) plus real failoverd processes, wired over loopback
HTTP. Nothing is mocked in-process — every check exercises the real wire.

## Files

| file | what it proves |
|---|---|
| `mock_upstream.py` | persona-engine mock upstream: stall/silent_stream/err4xx-5xx/flap/429(+Retry-After)/drop_after_commit/commit_then_stall/matrix frame sequencer, runtime-controllable via `/control/*` |
| `run_tests.py` | core semantics: window cut, invisible failover, never-replay-after-commit, cooldown lifecycle, fail-open probes, 429 taxonomy, cross-protocol conversion (65 checks) |
| `incident_tests.py` | reverse-engineered production incidents: TCP-blackhole userspace death, slow first token, 598 truncation, transient-401 recovery, overload flapping, pool exhaustion, client disconnect (26 checks) |
| `replay_tests.py` | production-timing replays + sticky sessions, betrayal one-way migration, weighted priority, evidence decay, dynamic window, error hygiene, fast-retry taxonomy (57 checks) |
| `matrix_tests.py` | the verdict matrix: every frame type before first visible output — role/reasoning/ping/comment/whitespace must never commit the hop (22 checks) |
| `persist_test.py` | redis write-through persistence: kill -9 mid-failure, restart, state survival (needs `redis://127.0.0.1:16379`) |

## Usage

```bash
# build the gateway binary into this directory first
go build -o failoverd ../cmd/failoverd
python3 run_tests.py       # core suite
python3 matrix_tests.py    # verdict matrix
python3 replay_tests.py    # needs config.yaml beside it (copy from repo docs or the test dir)
```

Ports: gateway 19090, mocks 19091-19094. Everything is loopback-only and
self-cleaning. The harness needs python3 (stdlib only) and the failoverd
binary; no other dependencies.
