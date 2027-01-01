// Package logtest points slog's default logger somewhere a test can use. The
// packages log through slog.Default() rather than an injected logger, so a
// test reaches their output by swapping the default. It imports nothing from
// the repository, so every package's tests can use it.
package logtest

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"testing"
)

// Silence discards everything logged through the default logger but what is logged
// with a context of With. Call it from a package's TestMain so a failing test's
// output is not buried in log lines.
func Silence() {
	slog.SetDefault(slog.New(byContext{with: func(h slog.Handler) slog.Handler { return h }}))
}

// With returns ctx with a Buffer of its own. What the code under test logs with that
// context, or with one made from it, goes there as JSON records at level and above. Unlike
// Capture it leaves the default logger alone, which has to be Silence's, so a parallel
// test can use it.
func With(ctx context.Context, level slog.Level) (context.Context, *Buffer) {
	buf := &Buffer{}
	return context.WithValue(ctx, sinkKey{}, slog.Handler(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: level}))), buf
}

type sinkKey struct{}

// byContext hands a record to the handler in its context, if there is one.
type byContext struct {
	with func(slog.Handler) slog.Handler // adds the logger's attributes and groups
}

func (b byContext) Enabled(ctx context.Context, level slog.Level) bool {
	h, ok := ctx.Value(sinkKey{}).(slog.Handler)
	return ok && h.Enabled(ctx, level)
}

func (b byContext) Handle(ctx context.Context, r slog.Record) error {
	h, ok := ctx.Value(sinkKey{}).(slog.Handler)
	if !ok {
		return nil
	}
	return b.with(h).Handle(ctx, r)
}

func (b byContext) WithAttrs(attrs []slog.Attr) slog.Handler {
	return byContext{with: func(h slog.Handler) slog.Handler { return b.with(h).WithAttrs(attrs) }}
}

func (b byContext) WithGroup(name string) slog.Handler {
	return byContext{with: func(h slog.Handler) slog.Handler { return b.with(h).WithGroup(name) }}
}

// Buffer is a concurrency-safe log sink: the code under test may log from
// its own goroutines while the test reads.
type Buffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *Buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *Buffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// Bytes returns a copy of what has been logged so far.
func (b *Buffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.b.Bytes())
}

// Capture routes the default logger to the returned Buffer as JSON records at
// level and above, until the test ends. The default logger is process-wide,
// so a test that captures must not call t.Parallel: serial tests never
// overlap the package's parallel ones, which is what keeps another test's
// lines out of the buffer.
func Capture(t testing.TB, level slog.Level) *Buffer {
	t.Helper()
	buf := &Buffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: level})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}
