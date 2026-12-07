package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

func openControlSocket(ctx context.Context, socketPath string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("connect to control socket %q: %w", socketPath, err)
	}
	return conn, nil
}

// sendCommand sends one command line and waits for the shim's one-line reply:
// "ok" or "ok backend=<name>", or "error: ...". It returns the backend the
// shim reported, if any.
func sendCommand(conn net.Conn, command string, timeout time.Duration) (backend string, err error) {
	if timeout > 0 { // 0: wait as long as it takes
		if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
			return "", fmt.Errorf("set control socket deadline: %w", err)
		}
	}
	if _, err := io.WriteString(conn, command+"\n"); err != nil {
		return "", fmt.Errorf("send %q command: %w", command, err)
	}
	reply, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("read reply to %q: %w", command, err)
	}
	fields := strings.Fields(reply)
	if len(fields) == 0 || fields[0] != "ok" {
		return "", fmt.Errorf("%q failed: %s", command, strings.TrimSpace(reply))
	}
	for _, f := range fields[1:] {
		if v, ok := strings.CutPrefix(f, "backend="); ok {
			backend = v
		}
	}
	return backend, nil
}
