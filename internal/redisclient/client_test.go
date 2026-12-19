package redisclient

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func startMockRESPServer(t *testing.T, handler func(cmd []string) string) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				for {
					cmd, err := readMockCmd(br)
					if err != nil {
						return
					}
					_, _ = io.WriteString(c, handler(cmd))
				}
			}(conn)
		}
	}()
	return ln.Addr().String(), func() {
		_ = ln.Close()
		<-done
	}
}

func readMockCmd(br *bufio.Reader) ([]string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}
	args := make([]string, n)
	for i := 0; i < n; i++ {
		szLine, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sz, err := strconv.Atoi(strings.TrimSpace(szLine[1:]))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(br, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:sz])
	}
	return args, nil
}

func TestClientPingAndNoScriptReload(t *testing.T) {
	var scriptLoaded atomic.Bool
	var evalCalls atomic.Int32
	addr, closeSrv := startMockRESPServer(t, func(cmd []string) string {
		switch strings.ToUpper(cmd[0]) {
		case "PING":
			return "+PONG\r\n"
		case "SCRIPT":
			scriptLoaded.Store(true)
			return "$40\r\n0123456789abcdef0123456789abcdef01234567\r\n"
		case "EVALSHA":
			evalCalls.Add(1)
			if !scriptLoaded.Load() {
				return "-NOSCRIPT No matching script. Please use EVAL.\r\n"
			}
			return "*4\r\n:1\r\n:4\r\n:0\r\n:250\r\n"
		default:
			return fmt.Sprintf("-ERR unknown %s\r\n", cmd[0])
		}
	})
	defer closeSrv()

	c := New(addr, 500*time.Millisecond, 4)
	defer c.Close()

	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("ping failed: %v", err)
	}
	res, err := c.EvalScript(context.Background(), "gcra", "return {1,4,0,250}", []string{"k"}, []string{"1"})
	if err != nil {
		t.Fatalf("EvalScript failed: %v", err)
	}
	if len(res) != 4 || res[0] != 1 || res[1] != 4 || res[3] != 250 {
		t.Fatalf("unexpected result: %v", res)
	}
	if evalCalls.Load() != 2 {
		t.Fatalf("expected 2 EVALSHA calls (NOSCRIPT + reload retry), got %d", evalCalls.Load())
	}
}
