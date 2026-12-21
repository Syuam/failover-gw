package failover

import (
	"crypto/rand"
	"encoding/hex"
)

// Only called on json.Valid input. Scan without allocating per message.
func hSpace(b []byte, i int) int {
	for i < len(b) && b[i] <= ' ' {
		i++
	}
	return i
}
func hEnd(b []byte, i int) int {
	depth := 0
	for ; i < len(b); i++ {
		switch b[i] {
		case '"':
			for i++; i < len(b) && b[i] != '"'; i++ {
				if b[i] == '\\' {
					i++
				}
			}
			if depth == 0 {
				return i + 1
			}
		case '[', '{':
			depth++
		case ']', '}':
			if depth == 0 {
				return i
			}
			depth--
			if depth == 0 {
				return i + 1
			}
		case ',':
			if depth == 0 {
				return i
			}
		}
	}
	return len(b)
}

// Plain messages have identical wire representations; never pass through
// tools, system prompts, multimodal content or unknown fields this way.
func historyText(b []byte) bool {
	if len(b) < 2 || b[0] != '{' {
		return false
	}
	role, text := false, false
	for i := hSpace(b, 1); i < len(b) && b[i] != '}'; {
		e := hEnd(b, i)
		key := b[i:e]
		i = hSpace(b, hSpace(b, e)+1)
		if i >= len(b) || b[i] != '"' {
			return false
		}
		e = hEnd(b, i)
		switch string(key) {
		case `"role"`:
			if role || string(b[i:e]) != `"user"` && string(b[i:e]) != `"assistant"` {
				return false
			}
			role = true
		case `"content"`:
			if text || e-i <= 2 {
				return false
			}
			text = true
		default:
			return false
		}
		i = hSpace(b, e)
		if i < len(b) && b[i] == ',' {
			i = hSpace(b, i+1)
		}
	}
	return role && text
}
func compactHistory(b []byte) ([]byte, *largeParts, error) {
	fail := func() ([]byte, *largeParts, error) { return nil, nil, errEnvelope }
	pos := hSpace(b, 0)
	if pos >= len(b) || b[pos] != '{' {
		return fail()
	}
	start, end := -1, -1
	seen := false
	for i := hSpace(b, pos+1); i < len(b) && b[i] != '}'; {
		e := hEnd(b, i)
		key := b[i:e]
		v := hSpace(b, hSpace(b, e)+1)
		if v >= len(b) {
			return fail()
		}
		if string(key) == `"messages"` {
			if seen || b[v] != '[' {
				return fail()
			}
			seen = true
			run := -1
			j := hSpace(b, v+1)
			for j < len(b) && b[j] != ']' {
				if b[j] != '{' {
					return fail()
				}
				k := hEnd(b, j)
				if historyText(b[j:k]) {
					if run < 0 {
						run = j
					}
					if k-run > end-start {
						start, end = run, k
					}
				} else {
					run = -1
				}
				j = hSpace(b, k)
				if j < len(b) && b[j] == ',' {
					j = hSpace(b, j+1)
				}
			}
			i = j + 1
		} else {
			i = hEnd(b, v)
		}
		i = hSpace(b, i)
		if i < len(b) && b[i] == ',' {
			i = hSpace(b, i+1)
		}
	}
	if start < 0 || len(b)-(end-start) > largeThreshold-100 {
		return fail()
	}
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return nil, nil, err
	}
	marker := []byte(`{"role":"user","content":"history_` + hex.EncodeToString(salt[:]) + `"}`)
	out := make([]byte, 0, len(b)-(end-start)+len(marker))
	out = append(out, b[:start]...)
	out = append(out, marker...)
	out = append(out, b[end:]...)
	body, p, err := compactLarge(out)
	if err != nil {
		return nil, nil, err
	}
	p.history = replayPart{data: b[start:end], offset: int64(start)}
	p.marker = marker
	return body, p, nil
}
