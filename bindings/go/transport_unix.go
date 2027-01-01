//go:build !windows

package meshcore

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"time"
)

func validateLocalSocket(socket string) error {
	if !filepath.IsAbs(socket) {
		return errors.New("absolute core socket required")
	}
	return nil
}

// LocalEndpoint returns the existing private socket for an absolute state directory.
func LocalEndpoint(directory string) (string, error) {
	if !filepath.IsAbs(directory) {
		return "", errors.New("absolute core state directory required")
	}
	return filepath.Join(directory, "core.sock"), nil
}

func dialLocal(ctx context.Context, socket string) (net.Conn, error) {
	return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "unix", socket)
}
