package failover

import "syscall"

// Keep the temporary upload file-backed. The mapping exists only during
// validation and routing; replay readers hold file offsets, never these bytes.
func (f *replayFile) pooledBody() ([]byte, error) {
	b, err := syscall.Mmap(int(f.f.Fd()), 0, int(f.size), syscall.PROT_READ, syscall.MAP_PRIVATE)
	if err != nil {
		return nil, errStorage
	}
	defer syscall.Munmap(b)
	return f.routeBody(b)
}
