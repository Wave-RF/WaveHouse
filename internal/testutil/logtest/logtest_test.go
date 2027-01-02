package logtest

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCapture_RoutesAndRestoresTheDefaultLogger(t *testing.T) {
	prev := slog.Default()
	t.Run("captured", func(t *testing.T) {
		buf := Capture(t, slog.LevelWarn)
		slog.Info("below the level")
		slog.Warn("kept", "k", "v")
		assert.NotContains(t, buf.String(), "below the level")
		assert.Contains(t, buf.String(), `"msg":"kept"`)
		assert.Contains(t, string(buf.Bytes()), `"k":"v"`)
	})
	assert.Same(t, prev, slog.Default(), "the previous default is restored when the capturing test ends")
}

func TestSilence(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	Silence()
	assert.NotSame(t, prev, slog.Default())
	slog.Error("discarded")
}

func TestWith(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	Silence()
	ctx, buf := With(t.Context(), slog.LevelInfo)
	other, otherBuf := With(t.Context(), slog.LevelInfo)
	below, cancel := context.WithCancel(ctx)
	defer cancel()
	slog.InfoContext(below, "kept", "k", "v")
	slog.DebugContext(ctx, "below the level")
	slog.Info("no context")
	slog.With("a", 1).WithGroup("g").WarnContext(other, "another test's", "k", "v")
	assert.Equal(t, 1, strings.Count(buf.String(), "\n"), buf.String())
	assert.Contains(t, buf.String(), `"msg":"kept","k":"v"`)
	assert.Equal(t, 1, strings.Count(otherBuf.String(), "\n"), otherBuf.String())
	assert.Contains(t, otherBuf.String(), `"msg":"another test's","a":1,"g":{"k":"v"}`)
}
