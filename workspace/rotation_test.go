package main

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

type mockRotatingWriter struct {
	mu            sync.Mutex
	writeCount    int
	buf           [][]byte
	rotationStart time.Time
	rotationDur   time.Duration
}

func (m *mockRotatingWriter) Write(p []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Check if we are currently in a rotation window
	now := time.Now()
	if !m.rotationStart.IsZero() && now.Sub(m.rotationStart) < m.rotationDur {
		return 0, fmt.Errorf("writer unavailable: log rotation in progress")
	}

	// Trigger rotation every 1000 successful writes
	if m.writeCount > 0 && m.writeCount%1000 == 0 {
		m.rotationStart = now
		m.rotationDur = 50 * time.Millisecond
		
		// Simulate blocking by releasing lock and sleeping
		m.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
		m.mu.Lock()
		
		m.rotationStart = time.Time{}
	}

	m.writeCount++
	cp := make([]byte, len(p))
	copy(cp, p)
	m.buf = append(m.buf, cp)
	return len(p), nil
}

type mockNormalWriter struct {
	mu  sync.Mutex
	buf [][]byte
}

func (m *mockNormalWriter) Write(p []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(p))
	copy(cp, p)
	m.buf = append(m.buf, cp)
	return len(p), nil
}

func TestSafeWriterRotation(t *testing.T) {
	mock := &mockRotatingWriter{}
	sw := NewSafeWriter(mock, WithMaxRetries(5), WithRetryInterval(10*time.Millisecond))

	var wg sync.WaitGroup
	numGoroutines := 100
	writesPerGoroutine := 1000

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(gId int) {
			defer wg.Done()
			for j := 0; j < writesPerGoroutine; j++ {
				msg := fmt.Sprintf("goroutine %d log %d", gId, j)
				n, err := sw.Write([]byte(msg))
				if err != nil {
					t.Errorf("Write failed: %v", err)
					return
				}
				if n != len(msg) {
					t.Errorf("Expected to write %d bytes, wrote %d", len(msg), n)
					return
				}
			}
		}(i)
	}

	wg.Wait()

	mock.mu.Lock()
	totalLogs := len(mock.buf)
	mock.mu.Unlock()

	expectedLogs := numGoroutines * writesPerGoroutine
	if totalLogs != expectedLogs {
		t.Errorf("Expected %d logs, got %d", expectedLogs, totalLogs)
	}
}

func TestSafeWriterHighConcurrency(t *testing.T) {
	mock := &mockRotatingWriter{}
	sw := NewSafeWriter(mock, WithMaxRetries(10), WithRetryInterval(5*time.Millisecond))

	var wg sync.WaitGroup
	numGoroutines := 10000
	writesPerGoroutine := 10

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(gId int) {
			defer wg.Done()
			for j := 0; j < writesPerGoroutine; j++ {
				msg := fmt.Sprintf("g %d l %d", gId, j)
				_, err := sw.Write([]byte(msg))
				if err != nil {
					t.Errorf("Write failed: %v", err)
					return
				}
			}
		}(i)
	}

	wg.Wait()

	mock.mu.Lock()
	totalLogs := len(mock.buf)
	mock.mu.Unlock()

	expectedLogs := numGoroutines * writesPerGoroutine
	if totalLogs != expectedLogs {
		t.Errorf("Expected %d logs, got %d", expectedLogs, totalLogs)
	}
}

func TestSafeWriterSwap(t *testing.T) {
	mock1 := &mockNormalWriter{}
	mock2 := &mockNormalWriter{}
	sw := NewSafeWriter(mock1, WithMaxRetries(5), WithRetryInterval(10*time.Millisecond))

	var wg sync.WaitGroup
	numGoroutines := 100
	writesPerGoroutine := 100

	// Start writing to mock1
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < writesPerGoroutine; j++ {
				_, _ = sw.Write([]byte("test"))
			}
		}()
	}

	// Swap to mock2 concurrently
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(5 * time.Millisecond)
		sw.Swap(mock2)
	}()

	wg.Wait()

	mock1.mu.Lock()
	len1 := len(mock1.buf)
	mock1.mu.Unlock()

	mock2.mu.Lock()
	len2 := len(mock2.buf)
	mock2.mu.Unlock()

	total := len1 + len2
	expected := numGoroutines * writesPerGoroutine
	if total != expected {
		t.Errorf("Expected total %d writes, got %d (mock1: %d, mock2: %d)", expected, total, len1, len2)
	}
}

func BenchmarkSafeWriter(b *testing.B) {
	mock := &mockNormalWriter{}
	sw := NewSafeWriter(mock, WithMaxRetries(5), WithRetryInterval(10*time.Millisecond))
	data := []byte("benchmark log entry")

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = sw.Write(data)
		}
	})
}

func BenchmarkRawWriter(b *testing.B) {
	mock := &mockNormalWriter{}
	data := []byte("benchmark log entry")

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = mock.Write(data)
		}
	})
}
