package main

import (
	"encoding/binary"
	"errors"
	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/failover"
	"github.com/Syuam/failover-gw/internal/metrics"
	"github.com/Syuam/failover-gw/internal/server"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type generation struct {
	handler http.Handler
	engine  *failover.Engine
	cfg     *config.Config
}
type gateway struct {
	current        atomic.Pointer[generation]
	admin          sync.Mutex
	reg            *metrics.Registry
	listenOverride string
}

func (g *gateway) install(c *config.Config, e *failover.Engine) {
	next := &generation{server.New(c, e, g.reg), e, c}
	e.ActivateLimits()
	g.current.Store(next)
}
func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/admin/") && (r.Method == "POST" || r.Method == "PUT") {
		g.admin.Lock()
		defer g.admin.Unlock()
	}
	active := g.current.Load()
	if d := active.cfg.UploadTimeout.D(); d > 0 {
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(d))
	}
	active.handler.ServeHTTP(w, r)
}
func (g *gateway) reload(raw []byte) error {
	cfg, err := config.Parse(raw)
	if err != nil {
		return errors.New("invalid configuration; check schema and routes")
	}
	if g.listenOverride != "" {
		cfg.Listen = g.listenOverride
	}
	g.admin.Lock()
	defer g.admin.Unlock()
	prev := g.current.Load()
	for _, u := range cfg.Upstreams {
		addr, err := url.Parse(u.BaseURL)
		if err != nil || addr.Hostname() == "" || (addr.Scheme != "http" && addr.Scheme != "https") || addr.User != nil || addr.RawQuery != "" || addr.Fragment != "" {
			return errors.New("invalid upstream URL")
		}
		if before, ok := prev.cfg.UpstreamByName(u.Name); ok && before.APIKey != "" && strings.TrimSpace(u.APIKey) == "" {
			return errors.New("missing upstream key")
		}
	}
	next, err := prev.engine.Reconfigure(cfg)
	if err != nil {
		return err
	}
	g.install(cfg, next)
	slog.Info("configuration activated", "upstreams", len(cfg.Upstreams), "models", len(cfg.Models))
	return nil
}

// Only a private runtime directory is suitable here. No reload route is
// registered on the public HTTP listener. The client checks SO_PEERCRED.
func (g *gateway) control(path string) (net.Listener, error) {
	if s, err := os.Lstat(path); err == nil && s.Mode()&os.ModeSocket != 0 {
		if err = os.Remove(path); err != nil {
			return nil, err
		}
	}
	l, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0600); err != nil {
		l.Close()
		return nil, err
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			g.handleControl(c)
		}
	}()
	return l, nil
}
func (g *gateway) handleControl(c net.Conn) {
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	const maxSize = 16 << 20
	var size uint32
	if binary.Read(c, binary.BigEndian, &size) != nil || size == 0 || size > maxSize {
		return
	}
	raw := make([]byte, size)
	if _, err := io.ReadFull(c, raw); err != nil {
		return
	}
	if err := g.reload(raw); err != nil {
		slog.Warn("reload rejected", "reason", err)
		io.WriteString(c, "ERROR: "+err.Error()+"\n")
		return
	}
	io.WriteString(c, "OK\n")
}
