package main

import (
	"encoding/binary"
	"fmt"
	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/failover"
	"github.com/Syuam/failover-gw/internal/metrics"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func sample(m, host string) []byte {
	return []byte(fmt.Sprintf(`{"master_key":"%s","upstreams":[{"name":"one","base_url":"%s","api_key":"%s"}],"models":{"%s":[{"upstream":"one","model":"%s"}]}}`, m, host, m, m, m))
}
func setup(t *testing.T, raw []byte) *gateway {
	t.Helper()
	c, err := config.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	g := &gateway{reg: metrics.New()}
	e := failover.NewEngine(c, nil, failover.NewHealth(time.Second, time.Minute, time.Hour), g.reg, nil)
	e.LoadWindows(t.TempDir() + "/w")
	g.install(c, e)
	return g
}
func request(g *gateway, m string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"`+m+`","messages":[{"role":"user","content":"ok"}]}`))
	r.Header.Set("Authorization", "Bearer "+m)
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w
}
func TestLive(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	upstream := func(key string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+key {
				t.Error("wrong credential")
			}
			if key == "old" {
				close(started)
				<-release
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"choices":[{"message":{"content":"%s"},"finish_reason":"stop"}]}`, key)
		}))
	}
	a, b := upstream("old"), upstream("new")
	defer a.Close()
	defer b.Close()
	defer unblock()
	g := setup(t, sample("old", a.URL))
	first := g.current.Load()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- request(g, "old") }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("old request not started")
	}
	path := t.TempDir() + "/reload"
	l, err := g.control(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	send := func(data []byte) string {
		c, err := net.Dial("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		binary.Write(c, binary.BigEndian, uint32(len(data)))
		c.Write(data)
		out, _ := io.ReadAll(c)
		return string(out)
	}
	valid := sample("new", b.URL)
	for _, bad := range []string{"{", `{"typo":1,` + string(valid[1:]), `{"listen":":1111",` + string(valid[1:]), strings.Replace(string(valid), `"master_key":"new"`, `"master_key":""`, 1)} {
		if !strings.HasPrefix(send([]byte(bad)), "ERROR") || g.current.Load() != first {
			t.Fatal("invalid config applied")
		}
	}
	if got := send(valid); got != "OK\n" {
		t.Fatal(got)
	}
	if g.current.Load().engine.Keys() != first.engine.Keys() {
		t.Fatal("key store lost")
	}
	if w := request(g, "new"); w.Code != 200 || !strings.Contains(w.Body.String(), "new") {
		t.Fatal(w.Code, w.Body)
	}
	if w := request(g, "old"); w.Code == 200 {
		t.Fatal("old auth still valid")
	}
	unblock()
	w := <-done
	if w.Code != 200 || !strings.Contains(w.Body.String(), "old") {
		t.Fatal(w.Code, w.Body)
	}
}
func TestConcurrent(t *testing.T) {
	raw := sample("a", "http://localhost")
	g := setup(t, raw)
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				r := httptest.NewRequest("GET", "/admin/api/windows", nil)
				r.Header.Set("Authorization", "Bearer a")
				w := httptest.NewRecorder()
				g.ServeHTTP(w, r)
				if w.Code != 200 {
					t.Error(w.Code)
				}
			}
		}()
	}
	for range 35 {
		if err := g.reload(raw); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
}
