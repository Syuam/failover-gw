# failover-gw

[English](README.md) | [中文](README.zh-CN.md)

[![CI](https://github.com/Syuam/failover-gw/actions/workflows/ci.yml/badge.svg)](https://github.com/Syuam/failover-gw/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

A small, self-hosted **failover gateway** for LLM upstreams: one OpenAI-compatible
endpoint in front of many providers, with a pre-output deadline, content-aware
delivery tracking, cooldowns and no replay after the customer has seen output.

Deploy it as a standalone service.
Billing, users and pricing stay in your existing gateway:
point one of its channels at `failover-gw` and let this service own upstream
selection and failover.

## Semantics

For every request the gateway walks an ordered candidate list:

1. **Pre-output window** (default 30s stream / 180s non-stream). A hop that stays
   silent for the whole window is cut and the next candidate is tried. Nothing
   is written to the client before the first effective frame, so the switch is
   invisible.
2. **Content commit**. The first visible content delta or tool call commits the
   hop. From that moment the hop is never replayed — a stream that breaks later
   is reported as a broken stream, not retried against another upstream.
3. **Empty delivery**. A stream that ends (`[DONE]`/EOF) with no content, or a
   200 JSON body without content/tool calls, counts as a failed hop.
4. **Cooldown**. Failed hops cool down with exponential backoff (30s → 2m by
   default); a delivered hop clears the record. When every candidate is cooling,
   the gateway probes them once (fail-open) instead of failing instantly.
5. **429 backoff**. Rate limits retry the same upstream twice (0.8s, 1.6s)
   before moving on; request faults (400/404/409/413/415/422) and 429s never
   cool an upstream down, credential/quota faults (401/402/403) and 5xx do.
6. **Order deadline** (default 360s) bounds the whole walk.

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

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/chat/completions` | OpenAI-compatible chat, stream and non-stream |
| GET | `/v1/models` | Configured model names |
| GET | `/healthz` | Liveness + per-upstream cooldown state |
| GET | `/metrics` | Prometheus text metrics |

## Configuration

See `config.example.yaml`. `${ENV}` references are expanded.

| Key | Default | Meaning |
|---|---|---|
| `listen` | `:8080` | Listen address |
| `master_key` | empty | Optional bearer key for this gateway |
| `window` | `30s` | Stream pre-output window per hop |
| `nonstream_window` | `180s` | Non-stream pre-output window per hop |
| `order_timeout` | `360s` | Whole-request budget |
| `cooldown_base` / `cooldown_max` | `30s` / `2m` | Failure backoff bounds |
| `upstreams[]` | — | `name`, `kind` (`openai` or `anthropic`), `base_url` (includes `/v1`), `api_key`, `headers` |
| `models{}` | — | client model → ordered `{upstream, model, priority, weight}` |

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
