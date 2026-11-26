package main

import (
	"context"
	"fmt"
	"io"
	"net"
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

func sendCommand(conn net.Conn, command string) error {
	if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return fmt.Errorf("set control socket write deadline: %w", err)
	}
	if _, err := io.WriteString(conn, command+"\n"); err != nil {
		return fmt.Errorf("send %q command: %w", command, err)
	}
	return nil
}
