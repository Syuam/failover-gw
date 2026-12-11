// Package persist gives failover-gw optional Redis-backed state survival.
//
// Design: memory stays authoritative — the hot request path never blocks on
// Redis. A flusher snapshots health/sticky/stats state every few seconds;
// at startup the last snapshot is hydrated back. This is single-instance
// semantics (the relay deployment shape): two gateways sharing one Redis
// would merely overwrite each other, not synchronize. Redis being down is
// fail-open — the gateway logs and continues purely in-memory.
//
// The client is a deliberately minimal RESP implementation instead of a
// dependency: the project is dependency-light by design and the command
// surface needed (SET with EX, GET, SCAN) is tiny.
package persist

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Client is a minimal synchronous RESP client with a single connection.
type Client struct {
	mu   sync.Mutex
	conn net.Conn
	rw   *bufio.ReadWriter
	addr string
	pass string
	db   int
}

// Dial connects to redis://[:password@]host[:port][/db].
func Dial(rawurl string) (*Client, error) {
	u, err := url.Parse(rawurl)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "redis" && u.Scheme != "rediss" {
		return nil, fmt.Errorf("unsupported scheme %q (want redis://)", u.Scheme)
	}
	host := u.Host
	if !strings.Contains(host, ":") {
		host += ":6379"
	}
	db := 0
	if p := strings.TrimPrefix(u.Path, "/"); p != "" {
		db, err = strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("invalid db in redis url: %v", err)
		}
	}
	pass, _ := u.User.Password()
	if u.User != nil && pass == "" {
		pass = u.User.Username() // redis://password@host form
	}
	c := &Client{addr: host, pass: pass, db: db}
	if err := c.connect(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Client) connect() error {
	conn, err := net.DialTimeout("tcp", c.addr, 3*time.Second)
	if err != nil {
		return err
	}
	c.conn = conn
	c.rw = bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	if c.pass != "" {
		if _, err := c.cmdLocked("AUTH", c.pass); err != nil {
			c.conn.Close()
			return fmt.Errorf("redis auth: %w", err)
		}
	}
	if c.db != 0 {
		if _, err := c.cmdLocked("SELECT", strconv.Itoa(c.db)); err != nil {
			c.conn.Close()
			return fmt.Errorf("redis select: %w", err)
		}
	}
	return nil
}

// cmdLocked writes one command and reads its reply. Caller holds mu.
func (c *Client) cmdLocked(args ...string) (any, error) {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := c.rw.WriteString(b.String()); err != nil {
		return nil, err
	}
	if err := c.rw.Flush(); err != nil {
		return nil, err
	}
	return c.readReplyLocked()
}

func (c *Client) readReplyLocked() (any, error) {
	line, err := c.rw.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 {
		return nil, errors.New("short redis reply")
	}
	payload := line[1 : len(line)-2]
	switch line[0] {
	case '+':
		return payload, nil
	case '-':
		return nil, errors.New("redis error: " + payload)
	case ':':
		n, _ := strconv.ParseInt(payload, 10, 64)
		return n, nil
	case '$':
		n, _ := strconv.Atoi(payload)
		if n < 0 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		got := 0
		for got < len(buf) {
			m, err := c.rw.Read(buf[got:])
			if err != nil {
				return nil, err
			}
			got += m
		}
		return string(buf[:n]), nil
	case '*':
		n, _ := strconv.Atoi(payload)
		if n < 0 {
			return nil, nil
		}
		items := make([]any, 0, n)
		for i := 0; i < n; i++ {
			it, err := c.readReplyLocked()
			if err != nil {
				return nil, err
			}
			items = append(items, it)
		}
		return items, nil
	}
	return nil, fmt.Errorf("unknown redis reply type %q", line[0])
}

// Do executes a command with one reconnect attempt on transport failure.
func (c *Client) Do(args ...string) (any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, err := c.cmdLocked(args...)
	if err != nil && !strings.HasPrefix(err.Error(), "redis error:") {
		// transport failure: single reconnect retry
		if cerr := c.connect(); cerr == nil {
			v, err = c.cmdLocked(args...)
		}
	}
	return v, err
}

// SetEx sets key=value with a TTL in seconds.
func (c *Client) SetEx(key, value string, ttlSeconds int) error {
	_, err := c.Do("SET", key, value, "EX", strconv.Itoa(ttlSeconds))
	return err
}

// Get returns the value or "" when missing.
func (c *Client) Get(key string) (string, error) {
	v, err := c.Do("GET", key)
	if err != nil {
		return "", err
	}
	s, _ := v.(string)
	return s, nil
}

// Scan returns all keys matching pattern (small keyspaces only — this gateway
// writes hundreds of keys at most, so a full scan is cheap).
func (c *Client) Scan(pattern string) ([]string, error) {
	var keys []string
	cursor := "0"
	for {
		v, err := c.Do("SCAN", cursor, "MATCH", pattern, "COUNT", "200")
		if err != nil {
			return nil, err
		}
		arr, ok := v.([]any)
		if !ok || len(arr) != 2 {
			return nil, errors.New("unexpected SCAN reply shape")
		}
		cursor, _ = arr[0].(string)
		batch, _ := arr[1].([]any)
		for _, k := range batch {
			if ks, ok := k.(string); ok {
				keys = append(keys, ks)
			}
		}
		if cursor == "0" {
			return keys, nil
		}
	}
}

// Close shuts the connection.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		c.conn.Close()
	}
}
