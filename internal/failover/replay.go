package failover

import (
	"errors"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
)

var errStorage = errors.New("replay storage unavailable")
var errSize = errors.New("request body too large")

type replayStore struct {
	used    atomic.Int64
	workers chan struct{}
}

type replayPart struct {
	data         []byte
	offset, size int64
}

func (p *replayPart) detach() { p.size = int64(len(p.data)); p.data = nil }

// One owner until output commits, plus one reference per transport body.
// RoundTrip may still be sending an upload when response headers arrive.
type replayFile struct {
	f              *os.File
	store          *replayStore
	size, reserved int64
	parts          *largeParts
	mu             sync.Mutex
	committed      bool
	readers        int
}

func (f *replayFile) reserve(n, limit int64) bool {
	for {
		used := f.store.used.Load()
		if n > limit-used {
			return false
		}
		if f.store.used.CompareAndSwap(used, used+n) {
			f.reserved += n
			return true
		}
	}
}
func (f *replayFile) commit() { f.mu.Lock(); defer f.mu.Unlock(); f.committed = true; f.closeIfIdle() }
func (f *replayFile) closeIfIdle() {
	if f.committed && f.readers == 0 && f.f != nil {
		f.f.Close()
		f.f = nil
		f.store.used.Add(-f.reserved)
	}
}

type replayReader struct {
	io.Reader
	file *replayFile
	once sync.Once
}

func (b *replayReader) Close() error {
	b.once.Do(func() { f := b.file; f.mu.Lock(); defer f.mu.Unlock(); f.readers--; f.closeIfIdle() })
	return nil
}
func (f *replayFile) open(build func(*os.File) io.Reader) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.committed {
		return nil, os.ErrClosed
	}
	f.readers++
	return &replayReader{Reader: build(f.f), file: f}, nil
}

// Keep upload I/O independent of the decoder pool: a slow sender must not
// pin a whole decoder. File names disappear before any user bytes are written.
func (e *Engine) capture(r *http.Request) (out *replayFile, err error) {
	fd, err := os.CreateTemp(e.cfg.SpoolDir, ".gw-replay-*")
	if err != nil {
		return nil, errStorage
	}
	f := &replayFile{f: fd, store: e.spoolState()}
	defer func() {
		if out == nil {
			f.commit()
		}
	}()
	if os.Remove(fd.Name()) != nil {
		return nil, errStorage
	}
	limit := e.cfg.SpoolMaxMiB << 20
	if r.ContentLength > maxRequest && !e.cfg.StatusOrRefusedOnly {
		return nil, errSize
	}
	if r.ContentLength > 0 && !f.reserve(r.ContentLength, limit) {
		return nil, errStorage
	}
	buf := make([]byte, 64<<10)
	for {
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		n, err := r.Body.Read(buf)
		if n > 0 {
			f.size += int64(n)
			if f.size > maxRequest && !e.cfg.StatusOrRefusedOnly {
				return nil, errSize
			}
			if r.ContentLength > 0 && f.size > r.ContentLength {
				return nil, io.ErrUnexpectedEOF
			}
			if f.size > f.reserved && !f.reserve(f.size-f.reserved, limit) {
				return nil, errStorage
			}
			if _, werr := fd.Write(buf[:n]); werr != nil {
				return nil, errStorage
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	if r.ContentLength > 0 && f.size != r.ContentLength {
		return nil, io.ErrUnexpectedEOF
	}
	return f, nil
}
func compactRequest(raw []byte, path string) ([]byte, *largeParts, error) {
	body, p, err := compactLarge(raw)
	if err == errEnvelope && path == "/v1/chat/completions" {
		body, p, err = compactHistory(raw)
	}
	if err == errEnvelope {
		body, p, err = compactOpaque(raw)
	}
	if err == nil && p != nil {
		p.seed = sessionSeed(raw)
	}
	return body, p, err
}
func (f *replayFile) decode(r *http.Request) ([]byte, error) {
	raw := make([]byte, f.size)
	if _, err := f.f.ReadAt(raw, 0); err != nil {
		return nil, errStorage
	}
	if f.size <= largeThreshold {
		return raw, nil
	}
	body, p, err := compactRequest(raw, r.URL.Path)
	if err != nil {
		return nil, err
	}
	// History fallback compacts a rebuilt envelope. Only history itself
	// references the original file; remaining offsets belong to that envelope.
	if p.marker != nil {
		p.history.detach()
	} else {
		for i := range p.values {
			p.values[i].detach()
		}
	}
	p.file = f
	f.parts = p
	return body, nil
}
func captureError(w http.ResponseWriter, err error) {
	switch err {
	case errStorage:
		capacityError(w)
	case errEnvelope, errSize:
		writeError(w, 413, err.Error())
	default:
		writeError(w, 400, "invalid request body")
	}
}
