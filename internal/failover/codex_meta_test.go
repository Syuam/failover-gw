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
