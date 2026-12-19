package redisclient

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Error represents a RESP2 error reply from Redis (e.g. NOSCRIPT).
type Error string

func (e Error) Error() string { return string(e) }

// IsNoScript returns true when Redis indicates an EVALSHA digest is missing.
func IsNoScript(err error) bool {
	var re Error
	return errors.As(err, &re) && strings.HasPrefix(string(re), "NOSCRIPT")
}

// Client is a minimal, zero-dependency RESP2 pooled TCP client optimized for
// rate limiter PING, SCRIPT LOAD, and EVALSHA commands.
type Client struct {
	addr       string
	timeout    time.Duration
	maxIdle    int
	mu         sync.Mutex
	idle       []*pooledConn
	scriptSHAs sync.Map
	closed     bool
}

type pooledConn struct {
	conn net.Conn
	br   *bufio.Reader
}

// New creates a new RESP2 Client targeting addr (host:port).
func New(addr string, timeout time.Duration, maxIdle int) *Client {
	if timeout <= 0 {
		timeout = 150 * time.Millisecond
	}
	if maxIdle <= 0 {
		maxIdle = 16
	}
	return &Client{
		addr:    addr,
		timeout: timeout,
		maxIdle: maxIdle,
	}
}

// Close closes all idle pooled connections.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	conns := c.idle
	c.idle = nil
	c.mu.Unlock()
	for _, pc := range conns {
		_ = pc.conn.Close()
	}
	return nil
}

func (c *Client) acquire(ctx context.Context) (*pooledConn, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errors.New("redisclient: closed")
	}
	if n := len(c.idle); n > 0 {
		pc := c.idle[n-1]
		c.idle = c.idle[:n-1]
		c.mu.Unlock()
		return pc, nil
	}
	c.mu.Unlock()

	d := net.Dialer{Timeout: c.timeout}
	conn, err := d.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return nil, err
	}
	return &pooledConn{conn: conn, br: bufio.NewReaderSize(conn, 4096)}, nil
}

func (c *Client) release(pc *pooledConn, healthy bool) {
	if !healthy {
		_ = pc.conn.Close()
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || len(c.idle) >= c.maxIdle {
		_ = pc.conn.Close()
		return
	}
	c.idle = append(c.idle, pc)
}

func (c *Client) do(ctx context.Context, args ...string) (any, error) {
	pc, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(c.timeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = pc.conn.SetDeadline(deadline)

	var buf strings.Builder
	buf.WriteByte('*')
	buf.WriteString(strconv.Itoa(len(args)))
	buf.WriteString("\r\n")
	for _, a := range args {
		buf.WriteByte('$')
		buf.WriteString(strconv.Itoa(len(a)))
		buf.WriteString("\r\n")
		buf.WriteString(a)
		buf.WriteString("\r\n")
	}

	if _, err := io.WriteString(pc.conn, buf.String()); err != nil {
		c.release(pc, false)
		return nil, err
	}

	resp, err := readRESP(pc.br)
	if err != nil {
		var re Error
		// Application-level Redis errors leave the TCP stream synchronized.
		c.release(pc, errors.As(err, &re))
		return nil, err
	}
	c.release(pc, true)
	return resp, nil
}

func readRESP(br *bufio.Reader) (any, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 || line[len(line)-2] != '\r' {
		return nil, fmt.Errorf("redisclient: malformed frame %q", line)
	}
	prefix := line[0]
	payload := line[1 : len(line)-2]

	switch prefix {
	case '+':
		return payload, nil
	case '-':
		return nil, Error(payload)
	case ':':
		return strconv.ParseInt(payload, 10, 64)
	case '$':
		n, err := strconv.Atoi(payload)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		b := make([]byte, n+2)
		if _, err := io.ReadFull(br, b); err != nil {
			return nil, err
		}
		return string(b[:n]), nil
	case '*':
		n, err := strconv.Atoi(payload)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		arr := make([]any, n)
		for i := 0; i < n; i++ {
			v, err := readRESP(br)
			if err != nil {
				return nil, err
			}
			arr[i] = v
		}
		return arr, nil
	default:
		return nil, fmt.Errorf("redisclient: unknown RESP prefix %q", prefix)
	}
}

// Ping verifies Redis connectivity.
func (c *Client) Ping(ctx context.Context) error {
	resp, err := c.do(ctx, "PING")
	if err != nil {
		return err
	}
	if s, ok := resp.(string); !ok || s != "PONG" {
		return fmt.Errorf("redisclient: unexpected PING reply %v", resp)
	}
	return nil
}

// LoadScript loads a Lua script into Redis and caches its SHA1 digest.
func (c *Client) LoadScript(ctx context.Context, name, source string) (string, error) {
	resp, err := c.do(ctx, "SCRIPT", "LOAD", source)
	if err != nil {
		return "", err
	}
	sha, ok := resp.(string)
	if !ok {
		return "", fmt.Errorf("redisclient: unexpected SCRIPT LOAD reply %v", resp)
	}
	c.scriptSHAs.Store(name, sha)
	return sha, nil
}

// EvalScript executes a named Lua script via EVALSHA, automatically reloading
// the script once if Redis responds with NOSCRIPT (e.g. after SCRIPT FLUSH or failover).
func (c *Client) EvalScript(ctx context.Context, name, source string, keys []string, args []string) ([]int64, error) {
	var sha string
	if v, ok := c.scriptSHAs.Load(name); ok {
		sha = v.(string)
	} else {
		sum := sha1.Sum([]byte(source))
		sha = hex.EncodeToString(sum[:])
	}

	buildCmd := func(digest string) []string {
		cmd := make([]string, 0, 3+len(keys)+len(args))
		cmd = append(cmd, "EVALSHA", digest, strconv.Itoa(len(keys)))
		cmd = append(cmd, keys...)
		cmd = append(cmd, args...)
		return cmd
	}

	resp, err := c.do(ctx, buildCmd(sha)...)
	if IsNoScript(err) {
		sha, err = c.LoadScript(ctx, name, source)
		if err != nil {
			return nil, err
		}
		resp, err = c.do(ctx, buildCmd(sha)...)
	}
	if err != nil {
		return nil, err
	}

	rawArr, ok := resp.([]any)
	if !ok {
		return nil, fmt.Errorf("redisclient: expected array reply, got %T", resp)
	}
	out := make([]int64, len(rawArr))
	for i, item := range rawArr {
		switch v := item.(type) {
		case int64:
			out[i] = v
		case string:
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return nil, err
			}
			out[i] = parsed
		default:
			return nil, fmt.Errorf("redisclient: unexpected element %T at %d", item, i)
		}
	}
	return out, nil
}
