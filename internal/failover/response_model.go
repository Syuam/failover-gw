package failover

import (
	"bytes"
	"encoding/json"
	"strings"
)

// Normalize only the top-level model, never text, tool arguments or usage.
// Leave control frames and completions without a model untouched.
func canonicalResponse(frame []byte, route string) []byte {
	if !bytes.Contains(frame, []byte(`"model"`)) {
		return frame
	}
	payload := bytes.TrimSpace(bytes.TrimPrefix(frame, []byte("data:")))
	var obj map[string]json.RawMessage
	if json.Unmarshal(payload, &obj) != nil {
		return frame
	}
	var got string
	if json.Unmarshal(obj["model"], &got) != nil {
		return frame
	}
	base, _ := splitEffort(route)
	if got == base {
		return frame
	}
	if _, effort := splitEffort(got); effort == "" && base != "gemini-3.8-flash" && base != "gemini-4-argon" {
		return frame
	}
	obj["model"], _ = json.Marshal(base)
	encoded, err := json.Marshal(obj)
	if err != nil {
		return frame
	}
	return bytes.Replace(frame, payload, encoded, 1)
}

// Only the local Messages translator may produce a PR billing snapshot.
// Preserve the supplier's standard usage counters and all model content.
func cleanWire(payload []byte, model string) []byte {
	var obj map[string]json.RawMessage
	if json.Unmarshal(payload, &obj) != nil {
		return payload
	}
	changed := false
	for k, v := range obj {
		if strings.EqualFold(k, "usage") {
			var usage map[string]json.RawMessage
			if json.Unmarshal(v, &usage) != nil {
				continue
			}
			for uk := range usage {
				if strings.EqualFold(uk, "billing_usage") {
					delete(usage, uk)
					obj[k], _ = json.Marshal(usage)
					changed = true
				}
			}
		}
		if model != "" && k == "model" {
			obj[k], _ = json.Marshal(model)
			changed = true
		}
	}
	if !changed {
		return payload
	}
	result, _ := json.Marshal(obj)
	return result
}

func cleanEvent(frame []byte) []byte {
	raw, ok := bytes.CutPrefix(bytes.TrimSpace(frame), []byte("data:"))
	if !ok {
		return frame
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' {
		return frame
	}
	return bytes.Replace(frame, raw, cleanWire(raw, ""), 1)
}
