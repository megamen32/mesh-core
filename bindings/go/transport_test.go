package meshcore

import (
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestLocalEndpointStableAndDistinct(t *testing.T) {
	if _, err := LocalEndpoint("relative"); err == nil {
		t.Fatal("accepted relative state directory")
	}
	dir := t.TempDir()
	first, err := LocalEndpoint(dir)
	if err != nil {
		t.Fatal(err)
	}
	second, err := LocalEndpoint(dir + string(filepath.Separator) + ".")
	if err != nil || first != second {
		t.Fatalf("same directory changed endpoint: %v", err)
	}
	other, err := LocalEndpoint(filepath.Join(dir, "other"))
	if err != nil || other == first {
		t.Fatal("different state directories share endpoint")
	}
	if runtime.GOOS == "windows" {
		if !strings.HasPrefix(first, "\\\\.\\pipe\\mesh-core-") {
			t.Fatal("Windows endpoint is not a local named pipe")
		}
	} else if first != filepath.Join(dir, "core.sock") {
		t.Fatal("existing Unix socket contract changed")
	}
	if _, err := New(first); err != nil {
		t.Fatal(err)
	}
}
