package usage

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/debrajrout/sutra/internal/store"
	"github.com/debrajrout/sutra/sdk/api"
)

// replyGate is a TCP proxy to Postgres that can hold back the server's replies.
// Requests still go through, so a statement can commit while its caller waits.
type replyGate struct {
	addr string
	ln   net.Listener
	mu   sync.RWMutex // held for writing while replies are blocked
}

func newReplyGate(t *testing.T, addr string) *replyGate {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	g := &replyGate{addr: addr, ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go g.serve(c)
		}
	}()
	return g
}

func (g *replyGate) serve(client net.Conn) {
	defer client.Close()
	server, err := net.Dial("tcp", g.addr)
	if err != nil {
		return
	}
	defer server.Close()
	go func() {
		_, _ = io.Copy(server, client)
		_ = server.Close()
	}()
	buf := make([]byte, 32<<10)
	for {
		n, err := server.Read(buf)
		if n > 0 {
			g.mu.RLock()
			_, werr := client.Write(buf[:n])
			g.mu.RUnlock()
			if werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// A shutdown that lands between a flush's commit and its reply must not write the
// same counts twice (#77).
func TestShutdownDuringFlushCountsOnceDB(t *testing.T) {
	base := os.Getenv("SUTRA_TEST_DB")
	if base == "" {
		t.Skip("SUTRA_TEST_DB not set")
	}
	ctx := t.Context()
	const name = "sutra_test_usage"
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	for _, q := range []string{`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`, `CREATE DATABASE ` + name} {
		if _, err := admin.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// In a key=value DSN the last value of a repeated key wins.
	dsn := base + " dbname=" + name
	direct, err := store.Open(ctx, dsn, 4, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(direct.Close)
	if _, err := direct.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const ns = "usage-shutdown"
	if err := direct.EnsureNamespace(ctx, ns); err != nil {
		t.Fatal(err)
	}
	total := func() (n int64) {
		t.Helper()
		if err := direct.Pool.QueryRow(ctx, `SELECT coalesce(sum(value), 0)::bigint FROM usage_daily WHERE ns = $1`, ns).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	pg := admin.Config()
	gate := newReplyGate(t, net.JoinHostPort(pg.Host, strconv.Itoa(int(pg.Port))))
	_, port, _ := strings.Cut(gate.ln.Addr().String(), ":")
	db, err := store.Open(ctx, dsn+" host=127.0.0.1 port="+port, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	// The first flush prepares the statement on the only connection. The next one then
	// needs no reply before it commits.
	db.Usage.Add(ns, api.UsageWorkflowsStarted, 1)
	if _, err := db.FlushUsage(ctx); err != nil {
		t.Fatal(err)
	}

	gate.mu.Lock()
	release := sync.OnceFunc(gate.mu.Unlock)
	defer release()
	db.Usage.Add(ns, api.UsageWorkflowsStarted, 10)
	loopCtx, stop := context.WithCancel(ctx)
	defer stop()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		RunFlusher(loopCtx, db, 10*time.Millisecond, slog.New(slog.DiscardHandler))
	}()
	for deadline := time.Now().Add(10 * time.Second); total() != 11; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the flush never committed: total %d", total())
		}
	}

	stop() // committed, but the flusher has not heard back yet
	select {
	case <-stopped: // gave up on the write
	case <-time.After(300 * time.Millisecond): // waiting for the answer
	}
	release()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the flusher did not stop")
	}
	if _, err := db.FlushUsage(ctx); err != nil { // the server's final flush
		t.Fatal(err)
	}
	if got := total(); got != 11 {
		t.Fatalf("stored %d starts after shutdown, want 11", got)
	}
}
