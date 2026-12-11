# Design

## The problem

An LLM upstream can accept a request, send `200 OK`, and then stay silent for a
long time — or die — before producing the first token. A gateway that has
already written SSE headers to the client cannot switch providers: the client
would see an empty 200, or worse, two answers if the next provider's content is
appended.

Most gateways solve this by only retrying before the response starts, which
leaves the client staring at a stalled stream. This gateway solves it by
keeping the first hop invisible until it produces something.

## Hop lifecycle

```
accept request
  -> pick candidates (priority desc, weight desc)
  -> for each candidate:
       open upstream request with a per-hop context
       wait for headers (bounded by window)
       read frames into a local buffer
       first effective frame?
         yes -> write SSE headers, flush buffer, stream through, never replay
         no  -> window expired / EOF / [DONE] / error
                close the hop, cool it down, try the next candidate
  -> all candidates failed -> 502
```

Nothing is written to the client before the commit point. That is what makes
the switch invisible and prevents duplicate output.

## Effective frames

| Protocol | Effective | Not effective |
|---|---|---|
| OpenAI chat SSE | non-empty `delta.content`, non-empty `delta.tool_calls` / `function_call` | role frame, `reasoning_content`, keepalive, empty deltas |
| OpenAI non-stream | non-empty `message.content`, tool calls | empty content, no choices |
| Anthropic SSE | `content_block_delta` with a non-empty `text_delta`, `tool_use` block start | `message_start`, `content_block_start` (text), `ping`, empty deltas |
| Anthropic non-stream | a `text` block with text, a `tool_use` block | empty content array |

`[DONE]` before any effective frame is an empty delivery: fail over. `[DONE]`
after content ends the response immediately — a keep-alive upstream that never
closes must not hang the client.

## Failure classification

| Failure | Cooldown? | Next hop? |
|---|---|---|
| connection error, timeout, 5xx | yes | yes |
| 429 | no (backoff 0.8s/1.6s, same hop; `Retry-After` honored unless >8s) | after retries |
| 400/404/409/413/415/422 | no — the request is bad, not the upstream | yes |
| 401/402/403 | yes — credential/quota fault | yes |
| window expired, empty stream/body | yes | yes |
| client disconnected | no | no |

## Health

Cooldown is per upstream, exponential from `cooldown_base` to `cooldown_max`
(30s → 2m by default). A delivered hop clears the record. When every candidate
is cooling the gateway probes them once (fail-open / half-open) rather than
failing instantly, and a failed probe re-cools the upstream with the same
escalating backoff. Revalidation after cooldown expiry is singleflight: at
most one in-flight request may try the recovering upstream. There is no
background health checker — probes burn tokens, so recovery is discovered by
real traffic only.

## Budgets

- `window`: per hop, before the first effective frame. It is a hard budget —
  role frames, reasoning tokens and keepalives do not extend it.
- `order_timeout`: whole request; each hop's window is clipped to the remaining
  budget.
- `stall_timeout`: after commit, upstream inactivity watchdog. Any upstream
  byte resets it; on expiry the upstream connection is cut so the client sees
  the stream end instead of hanging forever.

## Concurrency

One goroutine per request. Shared state is limited to the health map and the
metrics registry, both mutex-protected. Hop contexts derive from the client
request, so a disconnect cancels the in-flight upstream immediately.

## Non-goals

- Migrating a stream that already delivered content to another provider.
- Billing, users, pricing, quotas — those belong to the gateway in front.
- Protocol conversion at the edge (planned: Anthropic/Gemini adapters).
