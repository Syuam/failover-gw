package failover

import "testing"

func TestCodexTransportMetadata(t *testing.T) {
	n := nativeAdapter{path: "/responses"}
	for _, k := range []string{"codex.rate_limits", "codex.response.metadata", "responsesapi.websocket_timing"} {
		n.feed([]byte("event: " + k))
		if r, f := n.feed([]byte(`data: {"type":"` + k + `"}`)); r != SniffActivity || len(f) != 0 || n.semantic {
			t.Fatal(k)
		}
	}
	if r, _ := n.feed([]byte(`data: {"type":"response.output_text.delta","delta":"ok"}`)); r != SniffEffective {
		t.Fatal(r)
	}
	for _, v := range []string{`{"type":"codex.rate_limits","error":{"message":"bad"}}`, `{"type":"message_start"}`, `{"type":"response.failed"}`, `{"type":"codex.unknown"}`, `{"type":"sub2api.timing","error":{"code":"failed"}}`, `{"type":"sub2api.unknown"}`} {
		if r, _ := n.feed([]byte("data: " + v)); r != SniffFailed {
			t.Fatal(v)
		}
	}
}

func TestSubResponsesExtensions(t *testing.T) {
	n := nativeAdapter{path: "/responses", allowExtensions: true}
	for _, name := range []string{"sub2api.timing", "vendor.future", "ping"} {
		n.feed([]byte("event: " + name))
		if r, f := n.feed([]byte(`data: {"type":"` + name + `","delta":"private"}`)); r != SniffActivity || len(f) != 0 || n.semantic {
			t.Fatal(name, r)
		}
	}
	n.feed([]byte("event: vendor.empty"))
	n.feed([]byte("\n"))
	if r, _ := n.feed([]byte(`data: {"type":"response.output_text.delta","delta":"ok"}`)); r != SniffEffective {
		t.Fatal(r)
	}
	for _, v := range []string{`{"type":"message_start"}`, `{"type":"sub2api.timing","error":{"code":"failed"}}`, `{"type":"vendor.future","response":{"error":{"code":"failed"}}}`, `{"type":"error"}`} {
		if r, _ := n.feed([]byte("data: " + v)); r != SniffFailed {
			t.Fatal(v)
		}
	}

	n.feed([]byte("event: response.failed"))
	if r, _ := n.feed([]byte(`data: {"type":"sub2api.timing"}`)); r != SniffFailed {
		t.Fatal(r)
	}
}
