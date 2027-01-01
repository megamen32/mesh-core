package main

// Synthetic parent of the daemon: exercise the same Go Ready call as a
// product, then stop renewing it. The fixture owns exactly one child.
import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"time"

	meshcore "github.com/megamen32/mesh-core/bindings/go"
)

func run() error {
	if len(os.Args) == 3 && os.Args[1] == "endpoint" {
		endpoint, err := meshcore.LocalEndpoint(os.Args[2])
		if err != nil {
			return err
		}
		fmt.Println(endpoint)
		return nil
	}
	if len(os.Args) != 3 || os.Getenv("MESHD") == "" {
		return fmt.Errorf("usage: MESHD=... watchdog-fixture CONFIG SOCKET")
	}
	client, err := meshcore.New(os.Args[2])
	if err != nil {
		return err
	}
	daemon := exec.Command(os.Getenv("MESHD"), "--config", os.Args[1])
	daemon.Stderr = os.Stderr
	if err := daemon.Start(); err != nil {
		return err
	}
	childDone := make(chan struct{})
	go func() { _ = daemon.Wait(); close(childDone) }()
	defer func() {
		_ = daemon.Process.Kill()
		select {
		case <-childDone:
		case <-time.After(5 * time.Second):
		}
	}()
	stop := make(chan struct{})
	go func() {
		_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
		close(stop)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		if err := client.Ready(ctx, 500*time.Millisecond, 5*time.Second); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("Go Ready did not reach native meshd: %w", ctx.Err())
		case <-childDone:
			return fmt.Errorf("daemon exited before Go Ready")
		case <-stop:
			return nil
		case <-time.After(100 * time.Millisecond):
		}
	}
	fmt.Println("watched")
	select {
	case <-stop:
		return nil
	case <-childDone:
		return fmt.Errorf("daemon exited while its Go parent was alive")
	case <-time.After(60 * time.Second):
		return fmt.Errorf("watchdog fixture exceeded its time budget")
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
