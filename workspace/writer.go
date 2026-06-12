package main

import (
	"io"
	"sync"
	"time"
)

// SafeWriter wraps an io.Writer to ensure thread-safe writes and handle temporary writer unavailability.
type SafeWriter struct {
	mu            sync.Mutex
	w             io.Writer
	maxRetries    int
	tryInterval   time.Duration
}

// SafeWriterOption defines a configuration option for SafeWriter.
type SafeWriterOption func(*SafeWriter)

// WithMaxRetries sets the maximum number of retries for a write operation.
func WithMaxRetries(max int) SafeWriterOption {
	return func(sw *SafeWriter) {
		if max < 0 {
			max = 0
		}
		sw.maxRetries = max
	}
}

// WithRetryInterval sets the initial retry interval.
func WithRetryInterval(d time.Duration) SafeWriterOption {
	return func(sw *SafeWriter) {
		if d <= 0 {
			d = 10 * time.Millisecond
		}
		sw.tryInterval = d
	}
}

// NewSafeWriter creates a new SafeWriter wrapping the provided io.Writer.
func NewSafeWriter(w io.Writer, opts ...SafeWriterOption) *SafeWriter {
	sw := &SafeWriter{
		w:             w,
		maxRetries:    5,
		tryInterval:   10 * time.Millisecond,
	}
	for _, opt := range opts {
		opt(sw)
	}
	return sw
}

// Write writes p to the underlying writer. It retries on error or partial write.
func (sw *SafeWriter) Write(p []byte) (n int, err error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	var tempDelay time.Duration
	for i := 0; ; i++ {
		n, err = sw.w.Write(p)
		if err == nil && n == len(p) {
			return n, nil
		}

		if i >= sw.maxRetries {
			break
		}

		if tempDelay == 0 {
			tempDelay = sw.tryInterval
		} else {
			tempDelay *= 2
		}
		time.Sleep(tempDelay)
	}
	return n, err
}

// Swap replaces the underlying writer with a new one.
func (sw *SafeWriter) Swap(newWriter io.Writer) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	sw.w = newWriter
}
