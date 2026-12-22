package failover

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
)

// Keep only the small routing fields needed by the native request adapters.
// All other members, including unknown extensions, stay in the replay file.
type diskEnvelope struct {
	fields        []replayPart
	model         string
	effort        bool
	opaqueOptions bool
}

func (f *replayFile) routeBody(b []byte) ([]byte, error) {
	if !json.Valid(b) {
		return nil, errUnsupported
	}
	i := hSpace(b, 0)
	if i >= len(b) || b[i] != '{' {
		return nil, errUnsupported
	}
	route := map[string]anchorBytes{}
	env := &diskEnvelope{}
	start := -1
	last := 0
	finish := func() {
		if start >= 0 {
			env.fields = append(env.fields, replayPart{offset: int64(start), size: int64(last - start)})
			start = -1
		}
	}
	for i = hSpace(b, i+1); i < len(b) && b[i] != '}'; {
		end := hEnd(b, i)
		v := hSpace(b, hSpace(b, end)+1)
		next := hEnd(b, v)
		var key string
		if end-i <= 128 {
			if json.Unmarshal(b[i:end], &key) != nil {
				return nil, errUnsupported
			}
		}
		// Large option objects are opaque too. Never copy them into the Go heap.
		if (key == "thinking" || key == "reasoning" || key == "output_config") && next-v > 64<<10 {
			env.opaqueOptions = true
			key = ""
		}
		switch strings.ToLower(key) {
		case "model", "stream", "reasoning_effort", "reasoning", "thinking", "output_config":
			if key != strings.ToLower(key) || route[key] != nil {
				return nil, errUnsupported
			}
			finish()
			raw := bytes.TrimSpace(b[v:next])
			if len(raw) > 64<<10 {
				return nil, errUnsupported
			}
			route[key] = raw
		default:
			if start < 0 {
				start = i
			}
			last = next
		}
		i = hSpace(b, next)
		if i < len(b) && b[i] == ',' {
			i = hSpace(b, i+1)
		}
	}
	finish()
	if len(route["model"]) > 4096 || json.Unmarshal(route["model"], &env.model) != nil {
		return nil, errUnsupported
	}
	_, env.effort = route["reasoning_effort"]
	_, suffix := splitEffort(env.model)
	env.effort = env.effort || suffix != ""
	meta := make(map[string]json.RawMessage, len(route))
	for k, v := range route {
		meta[k] = json.RawMessage(v)
	}
	out, err := json.Marshal(meta)
	if err != nil {
		return nil, errUnsupported
	}
	f.parts = &largeParts{file: f, opaque: true, seed: sessionSeed(b), disk: env}
	return out, nil
}

func (p *largeParts) restoreDisk(req *http.Request, meta []byte) error {
	var target struct {
		Model string `json:"model"`
	}
	if json.Unmarshal(meta, &target) != nil {
		return errUnsupported
	}
	env := p.disk
	parts := env.fields
	if env.opaqueOptions && (env.effort || p.mappedEffort) {
		return errUnsupported
	}
	// Unmapped requests replay the original file byte for byte, even across hops.
	if target.Model == env.model && !env.effort && !p.mappedEffort {
		parts = []replayPart{{size: p.file.size}}
		meta = nil
	} else if len(parts) > 0 {
		meta = append(meta[:len(meta)-1], ',')
	}
	total := int64(len(meta))
	for _, v := range parts {
		total += v.size
	}
	if len(meta) > 0 {
		total += int64(len(parts))
	}
	req.ContentLength = total
	req.GetBody = func() (io.ReadCloser, error) {
		return p.file.open(func(file *os.File) io.Reader {
			readers := []io.Reader{bytes.NewReader(meta)}
			for i, v := range parts {
				if i > 0 {
					readers = append(readers, strings.NewReader(","))
				}
				readers = append(readers, io.NewSectionReader(file, v.offset, v.size))
			}
			if len(meta) > 0 && len(parts) > 0 {
				readers = append(readers, strings.NewReader("}"))
			}
			return io.MultiReader(readers...)
		})
	}
	var err error
	req.Body, err = req.GetBody()
	return err
}

func (e *Engine) needsChatTranslation(body []byte) bool {
	var m struct {
		Model  string
		Effort string `json:"reasoning_effort"`
	}
	if json.Unmarshal(body, &m) != nil {
		return false
	}
	route, _ := e.effortRoute(m.Model, m.Effort)
	for _, target := range e.cfg.Models[route] {
		if up, ok := e.cfg.UpstreamByName(target.Upstream); ok && up.Kind == "anthropic" {
			return true
		}
	}
	return false
}
