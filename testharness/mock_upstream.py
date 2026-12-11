#!/usr/bin/env python3
"""Mock LLM upstream for failover-gw integration testing.

Emulates an OpenAI-compatible or Anthropic-compatible provider endpoint with
switchable failure personas, controlled at runtime through /control.

Endpoints:
  POST /v1/chat/completions   (kind=openai)
  POST /v1/messages           (kind=anthropic)
  GET|POST /control/scenario?value=NAME   switch persona
  GET|POST /control/reset                 zero hit counter
  GET /control/stats                      {"hits": N}
  GET /control/model                      model name from last request
"""
import json
import os
import sys
import time
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

PORT = int(os.environ.get("MOCK_PORT", "0"))
NAME = os.environ.get("MOCK_NAME", "mock")
KIND = os.environ.get("MOCK_KIND", "openai")

state = {
    "scenario": os.environ.get("MOCK_SCENARIO", "healthy"),
    "hits": 0,
    "last_model": None,
    "stream_hits": 0,
    "nonstream_hits": 0,
}
lock = threading.Lock()

STALL_SECONDS = 20.0  # far beyond the 3s test window


def get_state(k):
    with lock:
        return state[k]


def bump(stream):
    with lock:
        state["hits"] += 1
        if stream:
            state["stream_hits"] += 1
        else:
            state["nonstream_hits"] += 1


def scenario():
    with lock:
        return state["scenario"]


def stall_seconds():
    with lock:
        return state.get("stall_override") or STALL_SECONDS


def anthropic_events(model, token):
    """One valid Anthropic messages stream."""
    yield "event: message_start\ndata: " + json.dumps({
        "type": "message_start",
        "message": {"id": "msg_mock", "type": "message", "role": "assistant",
                    "model": model, "content": [],
                    "usage": {"input_tokens": 9, "output_tokens": 1}},
    }) + "\n\n"
    yield "event: content_block_start\ndata: " + json.dumps({
        "type": "content_block_start", "index": 0,
        "content_block": {"type": "text", "text": ""},
    }) + "\n\n"
    yield "event: content_block_delta\ndata: " + json.dumps({
        "type": "content_block_delta", "index": 0,
        "delta": {"type": "text_delta", "text": token},
    }) + "\n\n"
    yield "event: message_delta\ndata: " + json.dumps({
        "type": "message_delta",
        "delta": {"stop_reason": "end_turn"},
        "usage": {"output_tokens": 5},
    }) + "\n\n"
    yield "event: message_stop\ndata: " + json.dumps({"type": "message_stop"}) + "\n\n"


def openai_frames(model, token, n_chunks=2):
    """OpenAI chat.completion.chunk frame dicts."""
    base = {"id": "chatcmpl-mock", "object": "chat.completion.chunk",
            "created": 1700000000, "model": model}
    frames = [dict(base, choices=[{"index": 0, "delta": {"role": "assistant"},
                                   "finish_reason": None}])]
    if n_chunks == 1:
        frames.append(dict(base, choices=[{"index": 0, "delta": {"content": token},
                                           "finish_reason": None}]))
    else:
        half = max(1, len(token) // 2)
        frames.append(dict(base, choices=[{"index": 0, "delta": {"content": token[:half]},
                                           "finish_reason": None}]))
        frames.append(dict(base, choices=[{"index": 0, "delta": {"content": token[half:]},
                                           "finish_reason": None}]))
    frames.append(dict(base, choices=[{"index": 0, "delta": {},
                                       "finish_reason": "stop"}]))
    return frames


def sse_text(frames):
    out = ""
    for f in frames:
        out += "data: " + json.dumps(f) + "\n\n"
    out += "data: [DONE]\n\n"
    return out


def openai_json(model, token):
    return {
        "id": "chatcmpl-mock", "object": "chat.completion", "created": 1700000000,
        "model": model,
        "choices": [{"index": 0,
                     "message": {"role": "assistant", "content": token},
                     "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 9, "completion_tokens": 5, "total_tokens": 14},
    }


def anthropic_json(model, token):
    return {
        "id": "msg_mock", "type": "message", "role": "assistant", "model": model,
        "content": [{"type": "text", "text": token}],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 9, "output_tokens": 5},
    }


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    # ---------- low level helpers ----------
    def _send_status(self, code, obj=None):
        body = json.dumps(obj or {"error": {"message": "mock %d" % code,
                                            "type": "mock_error"}}).encode()
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _send_json(self, obj):
        self._send_status(200, obj)

    def _sse_begin(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

    def _sse_chunk(self, data):
        payload = data.encode()
        try:
            self.wfile.write(("%x\r\n" % len(payload)).encode())
            self.wfile.write(payload + b"\r\n")
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            raise

    def _sse_end(self):
        try:
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _stall(self):
        time.sleep(stall_seconds())
        # then answer normally, way too late
        self._sse_begin()
        token = "%s-late" % NAME
        if KIND == "anthropic":
            for ev in anthropic_events(get_state("last_model") or "m", token):
                try:
                    self._sse_chunk(ev)
                except (BrokenPipeError, ConnectionResetError):
                    return
        else:
            for line in sse_text(openai_frames(get_state("last_model") or "m", token)).split("\n\n"):
                if line:
                    try:
                        self._sse_chunk(line + "\n\n")
                    except (BrokenPipeError, ConnectionResetError):
                        return
        self._sse_end()

    # ---------- routing ----------
    def do_GET(self):
        self._route()

    def do_POST(self):
        self._route()

    def _route(self):
        path = urlparse(self.path).path
        if path.startswith("/control/"):
            return self._control(path)
        if self.command != "POST":
            return self._send_status(405)
        if path not in ("/v1/chat/completions", "/v1/messages"):
            return self._send_status(404)
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        try:
            body = json.loads(raw.decode() or "{}")
        except Exception:
            body = {}
        stream = bool(body.get("stream"))
        bump(stream)
        with lock:
            state["last_model"] = body.get("model")
        self._serve(body, stream)

    def _control(self, path):
        if path == "/control/scenario":
            qs = parse_qs(urlparse(self.path).query)
            val = (qs.get("value") or [""])[0]
            if not val:
                try:
                    length = int(self.headers.get("Content-Length") or 0)
                    val = json.loads(self.rfile.read(length).decode() or "{}").get("value", "")
                except Exception:
                    val = ""
            with lock:
                state["scenario"] = val
            return self._send_json({"ok": True, "scenario": val})
        if path == "/control/stall":
            qs = parse_qs(urlparse(self.path).query)
            try:
                val = float((qs.get("seconds") or ["0"])[0])
            except ValueError:
                val = 0
            with lock:
                state["stall_override"] = val if val > 0 else None
            return self._send_json({"ok": True, "stall": val})

        if path == "/control/reset":
            with lock:
                state["hits"] = 0
                state["stream_hits"] = 0
                state["nonstream_hits"] = 0
            return self._send_json({"ok": True})
        if path == "/control/stats":
            with lock:
                snap = dict(state)
            return self._send_json(snap)
        return self._send_status(404)

    # ---------- persona engine ----------
    def _serve(self, body, stream):
        sc = scenario()
        model = body.get("model") or "m"
        token = "%s-ok" % NAME

        # scripted: N hits of 429 then healthy
        if sc == "flap429":
            sc = "err429" if get_state("hits") <= 2 else "healthy"

        # generic hit scripting: "seq:err401,healthy,healthy" — hit N plays step N-1,
        # the last step repeats forever
        if sc.startswith("seq:"):
            steps = sc[4:].split(",")
            n = get_state("hits")
            sc = steps[min(n - 1, len(steps) - 1)]

        if sc == "err429ra":
            body = json.dumps({"error": {"message": "slow down", "type": "rate_limit"}}).encode()
            try:
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Retry-After", "2")
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return

        if sc in ("err400", "err401", "err429", "err500", "err503"):
            return self._send_status(int(sc[3:]))

        if sc == "stall":
            return self._stall()

        if sc == "silent_stream" and stream:
            # 200 OK + SSE headers, then not a single byte — the TCP-accepts-but-
            # userspace-dead signature scaled down to application level
            self._sse_begin()
            time.sleep(stall_seconds())
            try:
                self._sse_end()
            except (BrokenPipeError, ConnectionResetError):
                pass
            return

        if sc == "role_then_stall" and stream:
            # send an activity frame immediately, then go silent past the window
            self._sse_begin()
            if KIND == "anthropic":
                evs = list(anthropic_events(model, "x"))
                self._sse_chunk(evs[0])
            else:
                fr = openai_frames(model, "x", n_chunks=1)
                self._sse_chunk("data: " + json.dumps(fr[0]) + "\n\n")
            time.sleep(stall_seconds())
            try:
                if KIND == "anthropic":
                    for ev in list(anthropic_events(model, "%s-late" % NAME))[1:]:
                        self._sse_chunk(ev)
                else:
                    fr = openai_frames(model, "%s-late" % NAME, n_chunks=1)
                    for f in fr[1:]:
                        self._sse_chunk("data: " + json.dumps(f) + "\n\n")
                    self._sse_chunk("data: [DONE]\n\n")
                self._sse_end()
            except (BrokenPipeError, ConnectionResetError):
                pass
            return

        if sc == "slow_first":
            time.sleep(1.2)
            # then fall through to healthy

        if not stream:
            if sc in ("empty_sse", "empty_json"):
                if KIND == "anthropic":
                    return self._send_json(anthropic_json(model, "") | {"content": []})
                return self._send_json(openai_json(model, ""))
            if KIND == "anthropic":
                return self._send_json(anthropic_json(model, token))
            return self._send_json(openai_json(model, token))

        # ---- streaming ----
        if sc == "empty_sse":
            self._sse_begin()
            if KIND == "anthropic":
                self._sse_chunk("event: message_start\ndata: " + json.dumps({
                    "type": "message_start",
                    "message": {"id": "msg_mock", "type": "message", "role": "assistant",
                                "model": model, "content": [], "usage": {"input_tokens": 1, "output_tokens": 0}},
                }) + "\n\n")
                self._sse_chunk("event: message_stop\ndata: " + json.dumps({"type": "message_stop"}) + "\n\n")
            else:
                self._sse_chunk(sse_text(openai_frames(model, "")[:1])[:-len("data: [DONE]\n\n")])
                self._sse_chunk("data: [DONE]\n\n")
            return self._sse_end()

        if sc == "commit_trickle":
            # frames every 300ms: any watchdog above that must let the stream finish
            self._sse_begin()
            fr = openai_frames(model, token, n_chunks=1)
            self._sse_chunk("data: " + json.dumps(fr[0]) + "\n\n")
            for f in fr[1:]:
                self._sse_chunk("data: " + json.dumps(f) + "\n\n")
                time.sleep(0.3)
            time.sleep(0.6)
            self._sse_chunk("data: " + json.dumps(dict(fr[1], choices=[{"index": 0, "delta": {"content": "-tail"}, "finish_reason": None}])) + "\n\n")
            self._sse_chunk("data: [DONE]\n\n")
            self._sse_end()
            return

        if sc == "commit_then_stall":
            # deliver one effective content frame, then go silent for a long time
            self._sse_begin()
            fr = openai_frames(model, token, n_chunks=1)
            self._sse_chunk("data: " + json.dumps(fr[0]) + "\n\n")
            self._sse_chunk("data: " + json.dumps(fr[1]) + "\n\n")
            time.sleep(stall_seconds())
            try:
                for f in fr[2:]:
                    self._sse_chunk("data: " + json.dumps(f) + "\n\n")
                self._sse_chunk("data: [DONE]\n\n")
                self._sse_end()
            except (BrokenPipeError, ConnectionResetError):
                pass
            return

        if sc == "drop_after_commit":
            # deliver one effective content frame, then die without [DONE]
            self._sse_begin()
            if KIND == "anthropic":
                evs = list(anthropic_events(model, token))
                for ev in evs[:3]:
                    self._sse_chunk(ev)
            else:
                fr = openai_frames(model, token, n_chunks=1)
                self._sse_chunk("data: " + json.dumps(fr[0]) + "\n\n")
                self._sse_chunk("data: " + json.dumps(fr[1]) + "\n\n")
            self.close_connection = True
            return  # no terminating chunk: connection just dies

        if sc.startswith("matrix:") and stream:
            # matrix:comma,separated,frame_types — emit each frame type in order,
            # then go silent. Types: role, reasoning, emptydelta, ping, comment,
            # whitespace, finishnull, content, done
            kinds = sc[7:].split(",")
            self._sse_begin()
            base = {"id": "chatcmpl-mock", "object": "chat.completion.chunk",
                    "created": 1700000000, "model": model}
            def frame(delta, finish=None):
                f = dict(base)
                f["choices"] = [{"index": 0, "delta": delta, "finish_reason": finish}]
                return "data: " + json.dumps(f) + "\n\n"
            emitted_content = False
            for k in kinds:
                if k == "role":
                    self._sse_chunk(frame({"role": "assistant"}))
                elif k == "reasoning":
                    self._sse_chunk(frame({"role": "assistant", "reasoning_content": "thinking hard..."}))
                elif k == "emptydelta":
                    self._sse_chunk(frame({}))
                elif k == "ping":
                    self._sse_chunk(": ping\n\n")
                elif k == "comment":
                    self._sse_chunk(": keepalive comment\n\n")
                elif k == "whitespace":
                    self._sse_chunk(frame({"content": "   "}))
                elif k == "finishnull":
                    self._sse_chunk(frame({}, None))
                elif k == "finishstop":
                    self._sse_chunk(frame({}, "stop"))
                elif k == "content":
                    self._sse_chunk(frame({"content": "%s-visible" % NAME}))
                    emitted_content = True
                elif k == "toolcall":
                    self._sse_chunk(frame({"tool_calls": [{"index": 0, "id": "c1", "type": "function", "function": {"name": "f", "arguments": ""}}]}))
                    emitted_content = True
                elif k == "done":
                    self._sse_chunk("data: [DONE]\n\n")
                    self._sse_end()
                    return
            # after the scripted frames: silence unless done was one of them
            time.sleep(stall_seconds())
            try:
                self._sse_end()
            except (BrokenPipeError, ConnectionResetError):
                pass
            return

        # healthy / slow_first path: full valid stream
        self._sse_begin()
        if KIND == "anthropic":
            for ev in anthropic_events(model, token):
                self._sse_chunk(ev)
        else:
            for line in sse_text(openai_frames(model, token)).split("\n\n"):
                if line:
                    self._sse_chunk(line + "\n\n")
        self._sse_end()


def main():
    if not PORT:
        print("MOCK_PORT required", file=sys.stderr)
        sys.exit(2)
    srv = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    srv.daemon_threads = True
    print("mock %s (%s) on 127.0.0.1:%d scenario=%s" % (NAME, KIND, PORT, state["scenario"]), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
