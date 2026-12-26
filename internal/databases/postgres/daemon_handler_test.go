package postgres

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestServe_ReturnsOnContextCancel(t *testing.T) {
	// A macOS temporary directory can already exceed the Unix socket path limit.
	t.Chdir(t.TempDir())
	l, err := net.Listen("unix", "walg.sock")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		serve(ctx, l, nil)
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return after context cancel")
	}
}
