# failover-gw

[中文](README.md) | [English](README.en.md)

[![CI](https://github.com/Syuam/failover-gw/actions/workflows/ci.yml/badge.svg)](https://github.com/Syuam/failover-gw/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

A small, self-hosted **failover gateway** for LLM upstreams: one OpenAI-compatible
endpoint in front of many providers, with a pre-output deadline, content-aware
delivery tracking, cooldowns and no replay after the customer has seen output.

Billing, users and pricing stay in your existing gateway: point one of its
channels at `failover-gw` and let this service own upstream selection and
failover.

## Semantics

For every request the gateway walks an ordered candidate list:

1. **Pre-output window** (default 30s stream / 180s non-stream). A hop that produces
   no **effective content** (visible text or a tool call) within the window is cut
   and the next candidate is tried. Role frames, reasoning tokens and heartbeats do
   not count and do not extend the window — they prove the upstream is alive, not
   that it is producing. Nothing is written to the client before the first effective
   frame, so the switch is invisible.
2. **Content commit**. The first visible content delta or tool call commits the
   hop. From that moment the hop is never replayed — a stream that breaks later
   is reported as a broken stream, not retried against another upstream.
3. **Empty delivery**. A stream that ends (`[DONE]`/EOF) with no content, or a
   200 JSON body without content/tool calls, counts as a failed hop.
4. **Cooldown**. Failed hops cool down with exponential backoff (30s → 2m by
   default); a delivered hop clears the record. When every candidate is cooling,
   the gateway probes them once (fail-open / half-open) instead of failing
   instantly — and a **failed probe re-cools the upstream with the same backoff**,
   so probes of a dead upstream converge to once per `cooldown_max` instead of
   making every user request pay a full pre-output window.

   Revalidation after a cooldown expires is **singleflight**: at most one request
   is admitted to try the recovering upstream at any moment, while concurrent
   requests treat it as still cooling and use the backups — a dead upstream never
   costs a whole herd of concurrent requests a full window each. Inconclusive
   probes (client hangup, 400/429) release the probe slot immediately.

   **No background health checking, by design**: in the LLM world a probe is not
   free — every probe is a real upstream call that burns tokens, burns quota and
   may consume rate-limit headroom. The correct cost of a dead upstream is zero,
   so recovery is discovered only by real traffic (the first request after a
   cooldown expires, or a fail-open probe piggybacked on a request that would
   have failed anyway) rather than by periodic heartbeat calls. The price is at
   most one extra pre-output window of recovery latency — far cheaper than
   round-the-clock probing.
5. **Retry taxonomy (switch vs retry)**. A failure earns a same-upstream retry
   only when it is both cheap and plausibly transient: **pre-header transport
   errors** (refused/reset before headers, the classic half-open pooled
   connection) retry once immediately; **fast 502/503/504** (failing within
   1.5s, overload blips) retry once after 300ms; 429 backs off per the next
   item. **Never retried — switched instead**: window timeouts and silence
   (retrying doubles the window cost on the same dead upstream), 401/402/403
   (credential/quota faults are deterministic), 400/422 (the request itself
   is wrong), empty deliveries (same input likely stays empty — diversity
   beats loyalty), anything after the first byte (correctness red line).
   Slow 5xx never retries either — doubling a 50s failure costs more than
   switching. Retries are hop-internal: the hop fails once for cooldown no
   matter how many attempts it burned. Tunables: `fast_retry` (default 1,
   negative disables) and `fast_retry_under` (default 1.5s).

6. **429 backoff**. Rate limits retry the same upstream twice (0.8s, 1.6s —
   an upstream `Retry-After` header is honored instead, unless it exceeds 8s,
   at which point switching providers is cheaper than waiting) before moving
   on (fail-open probe hops do not retry); request faults
   (400/404/409/413/415/422) and 429s never cool an upstream down,
   credential/quota faults (401/402/403) and 5xx do.
7. **Post-commit watchdog** (default 60s). Once content reached the client a hop can
   never be replayed, yet the upstream may still die mid-stream. The watchdog tracks
   post-commit upstream silence: any byte — even whitespace or ping frames — resets
   it, and on expiry the upstream connection is cut so the client sees the stream end
   instead of hanging forever.
8. **Order deadline** (default 360s) bounds the candidate walk; after commit the
   watchdog above takes over.

## Quick start

```bash
go build -o failoverd ./cmd/failoverd
cp config.example.yaml config.yaml   # edit upstreams and models
export PRIMARY_API_KEY=... SECONDARY_API_KEY=...
./failoverd -config config.yaml
```

```bash
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"my-model","stream":true,"messages":[{"role":"user","content":"hi"}]}'
```

## Dynamic scoring and session affinity

**Weighted priority (customer first)**: priority is not an absolute order,
just one input of the ranking formula —

```
effective rank = priority + priority_weight × measured success rate   (default weight 2)
```

A success-rate gap of `1/weight` (default 0.25) equals one tier. Example: A at
priority 3 with 30% success vs B at priority 2 with 80% → A=3.6 < B=3.6+,
**B takes the order**. A cheap tier must earn its cheapness with reliability;
the customer getting an answer always outranks loyalty to the cost ordering.
`priority_weight: 0` restores strict static priority.

**Session affinity** (`sticky_ttl`, default 30m): keeping a long conversation
on one upstream harvests its prompt cache (cached tokens bill at a fraction),
so each conversation — hashed from system + first user message — remembers
its last successful upstream and prefers going home, as long as home is not
cooling and its success-rate deficit stays within `sticky_margin` (default
0.2). A dead home is abandoned instantly and memory rewrites to the survivor;
a severely degraded home loses even its own threads — cache savings are not
worth dying for. Speed differences never break affinity: a slower home beats
a fast stranger.

**Migration is a one-way ticket**: an upstream that failed this conversation
earns a betrayal mark — even after it recovers and retakes the fleet-wide
lead, this thread never returns, because moving back costs a second cache
rebuild. New conversations carry no such history and route freely. Marks are
thread-scoped and always yield to the floor rule — when every candidate is
marked they are ignored: grudges must never cause an outage.

**Evidence has a half-life** (`evidence_half_life`, default 10m): measured
scores decay toward a neutral prior. Without decay a suppressed upstream
could never earn the traffic it needs to clear its name — an explore/exploit
deadlock; with decay, stale failures fade and recovering upstreams win
traffic back on merit.

## State persistence (optional)

With `redis_url` set, cooldown state, sticky session memory and measured
evidence are **written through to Redis on every mutation** — no snapshot
window — and hydrated from live keys at startup. Rolling deploys lose
nothing. Design boundaries:

- **Memory stays authoritative**: reads never hit Redis; writes are
  fire-and-log, so a Redis outage degrades persistence, never traffic
- **Single-instance semantics**: sharing one Redis across instances naturally
  syncs cooldowns/affinity/evidence, though the revalidation slot remains
  per-instance
- **Hydration is exact**: sticky TTLs restore from the keys' own TTL,
  betrayal entries from absolute expiry timestamps

## Error hygiene

Clients never see upstream errors verbatim. Two rules:

1. **Unified terminal errors**: when every candidate is exhausted the client
   gets one consistent OpenAI-shaped error (`server_error`/`upstream_unavailable`)
   — no upstream identity, no upstream error text, no supplier topology: those
   leak operational intelligence and confuse SDK retry logic. An upstream
   failure is either hidden completely by failover or flattened into this
   single shape.
2. **Mid-stream death must speak**: when a committed stream is cut, a unified
   error frame is appended before the end — a silently truncated stream looks
   like a finished answer that stopped mid-sentence, which is worse than an
   explicit interruption. Sole exception: when content completed (finish frame
   arrived) and only the `[DONE]` terminator is missing, the gateway synthesizes
   `[DONE]` and closes cleanly instead of alarming the client.

## Measured tie-ordering

Configured priority is a cost/quality tier and is **never crossed**; inside one
tier, candidates are ordered by measured evidence: each upstream's delivery
success rate (EWMA) and time to first byte are continuously recorded, so a
chronically silent upstream yields tie leadership to a stable one and users
stop paying window tax for static blind spots. Observable via
`failover_upstream_success_rate` / `failover_upstream_ttft_seconds` gauges.

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/chat/completions` | OpenAI-compatible chat, stream and non-stream |
| GET | `/v1/models` | Configured model names |
| GET | `/healthz` | Liveness + per-upstream cooldown state |
| GET | `/metrics` | Prometheus text metrics |
| GET | `/admin/api/upstreams` | upstream state + scores (JSON, for dashboards) |
| GET | `/admin/api/models` | model routing table with effective ranks |
| GET | `/admin/api/sticky` | live sticky sessions |
| GET | `/admin/api/events` | recent hop-decision events (ring buffer) |
| GET | `/admin/api/events/stream` | live SSE event stream |

## Configuration

See `config.example.yaml`. `${ENV}` references are expanded.

| Key | Default | Meaning |
|---|---|---|
| `listen` | `:8080` | Listen address |
| `master_key` | empty | Optional bearer key for this gateway |
| `window` | `30s` | Stream pre-output window per hop (hard budget, no activity extension) |
| `nonstream_window` | `180s` | Non-stream pre-output window per hop |
| `order_timeout` | `360s` | Whole-order candidate-walk budget |
| `stall_timeout` | `60s` | Post-commit upstream silence watchdog |
| `cooldown_base` / `cooldown_max` | `30s` / `2m` | Failure backoff bounds |
| `upstreams[]` | — | `name`, `kind` (`openai` or `anthropic`), `base_url` (includes `/v1`), `api_key`, `headers` |
| `models{}` | — | client model → ordered `{upstream, model, priority, weight}` |

**The window scales with request size**: prefill time grows linearly with
input length — a 200k-token conversation legitimately needs minutes to first
token while a one-liner should fail over fast. Effective window = base +
tokens/1000 × `window_per_1k` (capped by `window_max_extra`); tokens are
estimated as chars/4 — they size a timeout, never a bill. Overrides still
apply: explicit target/upstream `window` replaces the *base*, scaling adds
on top as before.

**Calibrate the window for slow upstreams**: a hard window cannot tell "dead"
apart from "slow" — long-context requests legitimately take 40s+ to first token.
A fleet-wide 30s default false-kills slow providers and, worse, **cascades**:
every candidate is cut in turn and the user gets a 502 although every provider
was merely slow. Give slow upstreams a larger budget via `upstreams[].window`
or per-binding `window` (target > upstream > global). The cost — slower dead
detection by exactly the calibrated amount — is a physical limit, not a design
flaw.

## Deploy

```bash
sudo install -m 755 failoverd /usr/local/bin/failoverd
sudo install -d /etc/failover-gw
sudo install -m 600 config.yaml /etc/failover-gw/config.yaml
sudo install -m 600 /dev/null /etc/failover-gw/env   # API keys as KEY=value
sudo install -m 644 deploy/failover-gw.service /etc/systemd/system/
sudo systemctl enable --now failover-gw
```

Docker: `docker run -p 8080:8080 -v $PWD/config.yaml:/config.yaml:ro -e PRIMARY_API_KEY ghcr.io/syuam/failover-gw:latest`
(the image entrypoint reads `/config.yaml`; override with `-config`).

Validate a config without starting the server: `failoverd -config config.yaml -check`.

Responses carry `X-Failover-Upstream` (the provider that served them); a final
502 carries `X-Failover-Attempts` (how many hops were tried).

## Metrics

```
failover_requests_total{model,result}
failover_hops_total{upstream,outcome}     # delivered|empty|window|error|client_gone
failover_hop_duration_seconds_sum{upstream}
failover_hop_duration_seconds_count{upstream}
```

## Status

- OpenAI-compatible upstreams: full support (stream + non-stream).
- Anthropic upstreams: text-only conversion (OpenAI in, Messages out, OpenAI
  SSE back). Requests carrying tools, tool_calls, `tool` messages or images are
  rejected with 400 until the full converter lands.
- `-version` prints the build; `-check` validates a config and exits.
- Planned: Gemini native upstreams, Anthropic tools/tool_calls conversion,
  multi-key pools, config hot reload, admin API, per-model window overrides.

## License

Apache-2.0. See `LICENSE` and `NOTICE`.
