package failover

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
)

var errEnvelope = fmt.Errorf("request structure exceeds 4 MiB after detaching large fields")

const maxRequest = 64 << 20
const largeThreshold = 4 << 20

// Large requests share a bounded admission budget. Unknown lengths are
// reserved at the maximum; do not rely on the caller supplying a length.
func readRequest(r *http.Request) ([]byte, error) {
	if r.ContentLength > 0 {
		buf := make([]byte, int(r.ContentLength))
		if _, err := io.ReadFull(r.Body, buf); err != nil {
			return nil, err
		}
		return buf, nil
	}
	// Avoid io.ReadAll's geometric reallocation for long chunked uploads.
	var chunks [][]byte
	total := 0
	for total <= maxRequest {
		b := make([]byte, 128<<10)
		n, err := io.ReadFull(r.Body, b)
		chunks = append(chunks, b[:n])
		total += n
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	return bytes.Join(chunks, nil), nil
}

// Large strings in text/image fields are opaque to the adapters. Swap them
// for request-local, random handles while mapping protocol envelopes. Restore
// original JSON string interiors with a scatter/gather reader on every hop.
// In spool mode detached values become file ranges before routing.
type largeParts struct {
	disk         *diskEnvelope
	mappedEffort bool
	seed         uint64
	prefix       []byte
	values       []replayPart
	file         *replayFile
	opaque       bool
	marker       []byte
	history      replayPart
}
type partsKey struct{}

func compactLarge(src []byte) ([]byte, *largeParts, error) {
	if !json.Valid(src) {
		return nil, nil, errUnsupported
	}
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return nil, nil, err
	}
	parts := &largeParts{prefix: []byte("gw_" + hex.EncodeToString(salt[:]) + "_")}
	var out bytes.Buffer
	last := 0
	for i := 0; i < len(src); i++ {
		if src[i] != '"' {
			continue
		}
		start := i + 1
		for i = start; i < len(src) && src[i] != '"'; i++ {
			if src[i] == '\\' {
				i++
			}
		}
		if i-start < 256 {
			continue
		}
		j := start - 2
		for j >= 0 && src[j] <= ' ' {
			j--
		}
		if j < 0 || src[j] != ':' {
			continue
		}
		j--
		for j >= 0 && src[j] <= ' ' {
			j--
		}
		if j < 0 || src[j] != '"' {
			continue
		}
		k := bytes.LastIndexByte(src[:j], '"')
		if k < 0 {
			continue
		}
		switch string(src[k+1 : j]) {
		case "text", "content", "url", "image_url", "input", "image_data", "data", "instructions", "prompt", "output", "system", "description", "file_data", "thinking", "signature":
		default:
			continue
		}
		if bytes.HasPrefix(src[start:i], []byte("data:image/")) {
			if comma := bytes.IndexByte(src[start:min(start+96, i)], ','); comma >= 0 {
				start += comma + 1
			}
		}
		if out.Len()+start-last > largeThreshold {
			return nil, nil, errEnvelope
		}
		out.Write(src[last:start])
		out.Write(parts.prefix)
		fmt.Fprintf(&out, "%08x", len(parts.values))
		parts.values = append(parts.values, replayPart{data: src[start:i], offset: int64(start)})
		last = i
	}
	if out.Len()+len(src)-last > largeThreshold {
		return nil, nil, errEnvelope
	}
	out.Write(src[last:])
	return out.Bytes(), parts, nil
}

// compactOpaque is a fallback for fragmented native payloads. Only fields
// never inspected or translated by a native adapter may be detached. Input
// was validated by compactLarge; skip complete nested values without decoding.
func compactOpaque(src []byte) ([]byte, *largeParts, error) {
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return nil, nil, err
	}
	p := &largeParts{prefix: []byte("raw_" + hex.EncodeToString(salt[:]) + "_"), opaque: true}
	var out bytes.Buffer
	depth, last, start := 0, 0, -1
	quotedEnd := func(i int) int {
		for i++; i < len(src); i++ {
			if src[i] == '"' {
				return i
			}
			if src[i] == '\\' {
				i++
			}
		}
		return len(src)
	}
	for i := 0; i < len(src); i++ {
		switch src[i] {
		case '"':
			k := i
			i = quotedEnd(i)
			if depth != 1 || i-k > 32 {
				continue
			}
			switch string(src[k+1 : i]) {
			case "messages", "tools", "input", "system", "instructions", "metadata", "documents", "functions", "contents", "prompt", "context":
			default:
				continue
			}
			j := i + 1
			for j < len(src) && src[j] <= ' ' {
				j++
			}
			if j >= len(src) || src[j] != ':' {
				continue
			}
			j++
			for j < len(src) && src[j] <= ' ' {
				j++
			}
			if j < len(src) && (src[j] == '[' || src[j] == '{') {
				start = j
			}
		case '{', '[':
			depth++
		case '}', ']':
			depth--
			if depth == 1 && start >= 0 {
				if out.Len()+start-last > largeThreshold {
					return nil, nil, errEnvelope
				}
				out.Write(src[last:start])
				fmt.Fprintf(&out, `"%s%08x"`, p.prefix, len(p.values))
				p.values = append(p.values, replayPart{data: src[start : i+1], offset: int64(start)})
				last = i + 1
				start = -1
			}
		}
	}
	if out.Len()+len(src)-last > largeThreshold {
		return nil, nil, errEnvelope
	}
	out.Write(src[last:])
	return out.Bytes(), p, nil
}

func (p *largeParts) restore(req *http.Request) error {
	buf, err := io.ReadAll(req.Body)
	req.Body.Close()
	if err != nil {
		return err
	}
	if p.disk != nil {
		return p.restoreDisk(req, buf)
	}
	var slices []replayPart
	var total int64
	part := func(v replayPart) { slices = append(slices, v); total += int64(len(v.data)) + v.size }
	add := func(v []byte) { part(replayPart{data: v}) }
	marker := p.marker
	for {
		i := bytes.Index(buf, p.prefix)
		if marker != nil {
			limit := i
			if limit < 0 {
				limit = len(buf)
			}
			if j := bytes.Index(buf[:limit], marker); j >= 0 {
				add(buf[:j])
				part(p.history)
				buf = buf[j+len(marker):]
				marker = nil
				continue
			}
			if i < 0 {
				return errUnsupported
			}
		}
		if i < 0 {
			add(buf)
			break
		}
		if p.opaque {
			if i == 0 || buf[i-1] != '"' {
				return errUnsupported
			}
			add(buf[:i-1])
		} else {
			add(buf[:i])
		}
		buf = buf[i+len(p.prefix):]
		if len(buf) < 8 {
			return errUnsupported
		}
		id, err := strconv.ParseUint(string(buf[:8]), 16, 32)
		if err != nil || id >= uint64(len(p.values)) {
			return errUnsupported
		}
		part(p.values[id])
		buf = buf[8:]
		if p.opaque {
			if len(buf) == 0 || buf[0] != '"' {
				return errUnsupported
			}
			buf = buf[1:]
		}
	}
	req.ContentLength = total
	req.GetBody = func() (io.ReadCloser, error) {
		build := func(file *os.File) io.Reader {
			readers := make([]io.Reader, len(slices))
			for i, s := range slices {
				if s.size > 0 {
					readers[i] = io.NewSectionReader(file, s.offset, s.size)
				} else {
					readers[i] = bytes.NewReader(s.data)
				}
			}
			return io.MultiReader(readers...)
		}
		if p.file != nil {
			return p.file.open(build)
		}
		return io.NopCloser(build(nil)), nil
	}
	req.Body, err = req.GetBody()
	return err
}
