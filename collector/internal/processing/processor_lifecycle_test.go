package processing

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func TestNewClosesRedisAndDLQOnSubsequentInitError(t *testing.T) {
	mr := miniredis.RunT(t)

	t.Run("redis closed when dlq path missing", func(t *testing.T) {
		beforeConns := mr.CurrentConnectionCount()
		p, err := New(Config{
			DedupeEnabled:   true,
			DedupeBackend:   "redis",
			DedupeRedisAddr: mr.Addr(),
			DLQEnabled:      true,
			DLQPath:         "",
		}, &fakeSink{}, nil, nil, nil)
		if err == nil {
			_ = p.Close()
			t.Fatal("expected New to fail when DLQPath is empty")
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if mr.CurrentConnectionCount() <= beforeConns {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("redis connection leaked after New error: got %d active connections, want <= %d", mr.CurrentConnectionCount(), beforeConns)
	})

	t.Run("redis and dlq closed when quarantine init fails", func(t *testing.T) {
		dir := t.TempDir()
		dlqPath := filepath.Join(dir, "dlq.ndjson")
		// Pass a directory path as quarantine file so os.OpenFile fails after
		// redisClient and dlqFile are both opened.
		quarantineDir := filepath.Join(dir, "quarantine-is-a-dir")
		if err := os.MkdirAll(quarantineDir, 0o755); err != nil {
			t.Fatalf("mkdir quarantine dir: %v", err)
		}

		beforeConns := mr.CurrentConnectionCount()
		p, err := New(Config{
			DedupeEnabled:   true,
			DedupeBackend:   "redis",
			DedupeRedisAddr: mr.Addr(),
			DLQEnabled:      true,
			DLQPath:         dlqPath,
			Schema: SchemaConfig{
				Mode:           "quarantine",
				QuarantinePath: quarantineDir,
			},
		}, &fakeSink{}, nil, nil, nil)
		if err == nil {
			_ = p.Close()
			t.Fatal("expected New to fail when quarantine path is a directory")
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if mr.CurrentConnectionCount() <= beforeConns {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if mr.CurrentConnectionCount() > beforeConns {
			t.Fatalf("redis connection leaked after quarantine init error: got %d, want <= %d", mr.CurrentConnectionCount(), beforeConns)
		}
		// Verify DLQ file was created and can be removed cleanly (no lingering lock/open handle issues).
		if err := os.Remove(dlqPath); err != nil {
			t.Fatalf("remove dlq file: %v", err)
		}
	})
}

func TestWriteQuarantineConcurrentWithCloseRaceFree(t *testing.T) {
	quarantinePath := filepath.Join(t.TempDir(), "quarantine.ndjson")
	p, err := New(Config{
		Schema: SchemaConfig{
			Mode:           "quarantine",
			QuarantinePath: quarantinePath,
		},
	}, &fakeSink{}, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 25; j++ {
				p.writeQuarantine([]byte(`{"event":"bad"}`), errors.New("schema mismatch"))
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		time.Sleep(time.Millisecond)
		_ = p.Close()
		// Second Close must remain idempotent and race-free.
		_ = p.Close()
	}()

	close(start)
	wg.Wait()

	p.quarantineMu.Lock()
	qf := p.quarantineFile
	p.quarantineMu.Unlock()
	if qf != nil {
		t.Fatalf("expected quarantineFile to be nil after Close, got %v", qf)
	}
}
