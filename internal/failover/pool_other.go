//go:build !linux

package failover

func (f *replayFile) pooledBody() ([]byte, error) {
	if f.size > maxRequest {
		return nil, errSize
	}
	b := make([]byte, f.size)
	if _, err := f.f.ReadAt(b, 0); err != nil {
		return nil, errStorage
	}
	return f.routeBody(b)
}
