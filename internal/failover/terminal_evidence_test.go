package failover

import (
	"fmt"
	"strings"
	"testing"
)

func TestTerminalEvidence(t *testing.T) {
	d := inspectTerminal([]byte(`data: {"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"max_output_tokens":1180,"output":[{"type":"reasoning","encrypted_content":"SECRET"},{"type":"compaction"},{"type":"shell_call"}],"usage":{"input_tokens":132908,"output_tokens":1180,"output_tokens_details":{"reasoning_tokens":1180}}}}`), "response.incomplete")
	if !d.Parsed || d.Mismatch || d.Stop != "max_output_tokens" || d.MaxOutput != 1180 || d.Input != 132908 || d.Output != 1180 || d.Reasoning != 1180 || d.Compactions != 1 || d.Tools != 1 || d.ReasoningItems != 1 {
		t.Fatal(d)
	}
	b := inspectTerminal([]byte(`data: {"type":"SECRET","error":{"message":"SECRET"},"response":{"status":"SECRET","incomplete_details":{"reason":"SECRET"}}}`), "SECRET2")
	if !b.Error || !b.Mismatch || strings.Contains(fmt.Sprint(d, b), "SECRET") {
		t.Fatal("redaction")
	}
	if inspectTerminal(make([]byte, 1<<20+1), "").Event != "oversize" {
		t.Fatal("size")
	}
}
