//go:build windows

package meshcore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"time"
	"unsafe"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"
)

const pipePrefix = "\\\\.\\pipe\\"

func validateLocalSocket(socket string) error {
	if !strings.HasPrefix(socket, pipePrefix) {
		return errors.New("local core named pipe required")
	}
	name := strings.TrimPrefix(socket, pipePrefix)
	if len(name) == 0 || len(name) > 240 {
		return errors.New("invalid core named pipe name")
	}
	for _, c := range name {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' ||
			c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return errors.New("invalid core named pipe name")
		}
	}
	return nil
}

// LocalEndpoint maps an absolute configured state-directory spelling to a
// stable, bounded local pipe name. The same state directory must be supplied
// by the product on every restart; no discovery or TCP fallback is involved.
func LocalEndpoint(directory string) (string, error) {
	volume := filepath.VolumeName(directory)
	if !filepath.IsAbs(directory) || len(volume) != 2 || volume[1] != ':' {
		return "", errors.New("absolute local core state directory required")
	}
	hash := sha256.Sum256([]byte(filepath.Clean(directory)))
	return fmt.Sprintf("%smesh-core-%x", pipePrefix, hash), nil
}

var getNamedPipeServerProcessID = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetNamedPipeServerProcessId")

func serverPID(handle uintptr) (uint32, error) {
	if err := getNamedPipeServerProcessID.Find(); err != nil {
		return 0, errors.New("core pipe peer unavailable")
	}
	var pid uint32
	ok, _, _ := getNamedPipeServerProcessID.Call(handle, uintptr(unsafe.Pointer(&pid)))
	if ok == 0 || pid == 0 {
		return 0, errors.New("core pipe peer unavailable")
	}
	return pid, nil
}

// The daemon's DACL denies foreign callers and its server-side kernel PID
// check only arms the actual parent. Conversely a local pipe name is not a
// signature: verify the kernel-reported server's user before writing HTTP.
func verifyLocalServer(conn net.Conn) error {
	file, ok := conn.(interface{ Fd() uintptr })
	if !ok {
		return errors.New("core pipe peer unavailable")
	}
	handle := file.Fd()
	pid, err := serverPID(handle)
	if err != nil {
		return err
	}
	process, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, pid)
	if err != nil {
		return errors.New("core pipe peer unavailable")
	}
	defer windows.CloseHandle(process)
	var token windows.Token
	if err := windows.OpenProcessToken(process, windows.TOKEN_QUERY, &token); err != nil {
		return errors.New("core pipe peer unavailable")
	}
	defer token.Close()
	peer, err := token.GetTokenUser()
	if err != nil {
		return errors.New("core pipe peer unavailable")
	}
	own, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil || own == nil || peer == nil || own.User.Sid == nil || peer.User.Sid == nil || !own.User.Sid.Equals(peer.User.Sid) {
		return errors.New("core pipe peer user differs")
	}
	if current, err := serverPID(handle); err != nil || current != pid {
		return errors.New("core pipe peer changed")
	}
	return nil
}

func dialLocal(ctx context.Context, socket string) (net.Conn, error) {
	// winio provides cancellable overlapped I/O with connection deadlines,
	// and opens the pipe with anonymous impersonation level.
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	conn, err := winio.DialPipeContext(ctx, socket)
	if err != nil {
		return nil, err
	}
	if err = verifyLocalServer(conn); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}
