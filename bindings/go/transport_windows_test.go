//go:build windows

package meshcore

import (
	"net"
	"strings"
	"testing"
)

func TestWindowsEndpointRejectsForeignNames(t *testing.T) {
	for _, path := range []string{
		"C:\\state\\core.sock",
		"\\\\host\\pipe\\core",
		"\\\\.\\pipe\\",
		"\\\\.\\pipe\\sub\\core",
		"\\\\.\\pipe\\core/other",
		"\\\\.\\pipe\\core:other",
		"\\\\.\\pipe\\" + strings.Repeat("x", 241),
	} {
		if _, err := New(path); err == nil {
			t.Errorf("accepted invalid endpoint: %q", path)
		}
	}
	if _, err := New("\\\\.\\pipe\\mesh-core-012345"); err != nil {
		t.Fatal(err)
	}
}

func TestWindowsEndpointRequiresLocalState(t *testing.T) {
	for _, path := range []string{"\\\\server\\share\\state", "\\\\.\\pipe\\state", "C:relative"} {
		if _, err := LocalEndpoint(path); err == nil {
			t.Errorf("accepted non-local state directory: %q", path)
		}
	}
}

func TestWindowsPeerMustBeKernelPipe(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	if err := verifyLocalServer(left); err == nil {
		t.Fatal("accepted a transport without a kernel pipe")
	}
}
