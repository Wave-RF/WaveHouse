package app

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/config"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/mq/natstest"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// natsConfig is testConfig on mq.backend: nats against url, connected as the
// shipped wavehouse user, the block otherwise as config.Load leaves it.
func natsConfig(t *testing.T, url string) *config.Config {
	t.Helper()
	pw := filepath.Join(t.TempDir(), "nats-password")
	require.NoError(t, os.WriteFile(pw, []byte(natstest.Password(natstest.WaveHouseUser)+"\n"), 0o600))
	cfg := testConfig(t, writeSettings(t, nil))
	cfg.MQ.Backend = config.MQNATS
	cfg.MQ.NATS = config.MQNATSConfig{
		URLs: []string{url}, User: natstest.WaveHouseUser, PasswordFile: pw,
		SubjectPrefix: "wh", Partitions: 4, Shards: 8, IngestConsumer: "wh-ingest",
		ConnectTimeout: 5 * time.Second, PublishTimeout: 5 * time.Second, TopologyWait: 10 * time.Second,
	}
	return cfg
}

// mq.backend: nats wires the external broker in place of the embedded one,
// and a role split that the embedded MQ cannot serve boots on it. The worker
// consumes the operator's durable; the operator deleting it ends the worker,
// and with it Run, naming the component.
func TestNew_NATSBackend(t *testing.T) {
	t.Parallel()
	srv := natstest.Start(t)
	cfg := natsConfig(t, srv.URL())
	cfg.Roles = []config.Role{config.RoleAPI, config.RoleIngest}
	a := newApp(t, cfg, Options{})

	_, ok := a.MQ().(*mq.ExternalNATS)
	require.True(t, ok, "mq.backend: nats wires mq.ExternalNATS, got %T", a.MQ())
	assert.Equal(t, []string{
		"clickhouse", "schema discovery", "dedupe", "mq", "cache", "coord",
		"hub bridge", "keepalive", "ingest worker",
		"auth", "sighup", "settings watcher", "http server",
	}, componentNames(a))
	_, err := os.Stat(filepath.Join(cfg.DataDir, "nats"))
	assert.True(t, os.IsNotExist(err), "nothing is kept under data_dir/nats")

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	// Once the worker has bound it, the durable has a pull waiting.
	require.Eventually(t, func() bool {
		c, err := srv.Operator.JetStream().Consumer(ctx, "WH_INGEST_0", "wh-ingest-0")
		return err == nil && c.CachedInfo().NumWaiting > 0
	}, 10*time.Second, 20*time.Millisecond, "the ingest worker pulls from the operator's durable")
	require.NoError(t, srv.Operator.DeleteIngestDurables(ctx))
	err = <-done
	require.ErrorIs(t, err, mq.ErrDeliveryEnded)
	assert.True(t, strings.HasPrefix(err.Error(), "ingest worker: "), "the failing component names itself: %v", err)
}

// Under mq.backend: nats the history's retention is the operator's stream
// policy, so a tenant's gap window is checked against what the history keeps,
// at boot and after a reload.
func TestNew_NATSChecksGapWindowsAgainstTheHistory(t *testing.T) { //nolint:paralleltest // captures the default logger
	srv := natstest.Start(t)
	cfg := natsConfig(t, srv.URL())
	cfg.Roles = config.AllRoles()
	cfg.Coord.Backend = config.CoordNATS
	day := map[string]any{"keepalive_interval": 30, "keepalive_buckets": 3, "gap_window_minutes": 24 * 60, "subscriber_queue": 64}
	rewriteSettings(t, cfg.Settings.Dir, map[string]any{"stream": day})
	a := newApp(t, cfg, Options{})

	// Captured after New: the boot check already warned for this window, so
	// reloading it again warns nobody: only a changed window does.
	logs := logtest.Capture(t, slog.LevelWarn)
	warned := func() int { return strings.Count(logs.String(), "keeps less than this tenant's gap window") }
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Zero(t, warned(), "boot checked a day's window against the shipped history already")

	day["gap_window_minutes"] = 2 * 24 * 60
	rewriteSettings(t, cfg.Settings.Dir, map[string]any{"stream": day})
	_, adopted = a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Equal(t, 1, warned(), "a reload checks the new window")
}

// Under mq.backend: nats each served tenant's mq.max_bytes_gb reaches the
// broker, which keeps the budget itself on the shared partitions: at boot,
// and again after a reload changes it.
func TestNew_NATSHandsOverTenantByteBudgets(t *testing.T) {
	t.Parallel()
	srv := natstest.Start(t)
	cfg := natsConfig(t, srv.URL())
	cfg.Roles = config.AllRoles()
	cfg.Coord.Backend = config.CoordNATS
	rewriteSettings(t, cfg.Settings.Dir, map[string]any{"mq": map[string]any{"max_bytes_gb": 7}})
	a := newApp(t, cfg, Options{})

	broker, ok := a.MQ().(*mq.ExternalNATS)
	require.True(t, ok)
	assert.Equal(t, int64(7)<<30, broker.MaxBytes(tenant.Default), "the budget the broker refuses the tenant's publishes past")

	rewriteSettings(t, cfg.Settings.Dir, map[string]any{"mq": map[string]any{"max_bytes_gb": 3}})
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Equal(t, int64(3)<<30, broker.MaxBytes(tenant.Default))
}

// /readyz consults the external broker in every process that has one, the
// ops listener of a process without the api role included: ready while the
// connection is up, 503 naming the queue once it is gone, and the ClickHouse
// pools answer for themselves either way.
func TestNew_NATSReadiness(t *testing.T) {
	srv := natstest.Start(t)
	cfg := natsConfig(t, srv.URL())
	cfg.Roles = []config.Role{config.RoleIngest}
	cfg.Coord.Backend = config.CoordNATS
	a := newApp(t, cfg, Options{})

	rec := get(t, a.Handler(), "/readyz")
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Contains(t, rec.Body.String(), "clickhouse: ", "no pool answers")
	assert.NotContains(t, rec.Body.String(), "mq: ", "the queue is connected")

	srv.Shutdown()
	require.Eventually(t, func() bool {
		return strings.Contains(get(t, a.Handler(), "/readyz").Body.String(), "mq: message queue unavailable: not connected to nats")
	}, 10*time.Second, 20*time.Millisecond, "the disconnect makes the process unready, naming the queue")
}

// A cluster never reached within topology_wait refuses boot as unavailable.
func TestNew_NATSUnreachable(t *testing.T) {
	t.Parallel()
	cfg := natsConfig(t, "nats://"+closedAddr(t))
	cfg.MQ.NATS.TopologyWait = time.Millisecond
	_, err := New(t.Context(), Options{Config: cfg})
	require.ErrorIs(t, err, mq.ErrUnavailable)
	assert.ErrorContains(t, err, "mq open")
}

// The operator's topology missing a piece refuses boot with the finding.
func TestNew_NATSTopologyMissing(t *testing.T) {
	t.Parallel()
	srv := natstest.Start(t)
	require.NoError(t, srv.Operator.JetStream().DeleteStream(t.Context(), "WH_DLQ"))
	cfg := natsConfig(t, srv.URL())
	cfg.MQ.NATS.TopologyWait = time.Millisecond
	_, err := New(t.Context(), Options{Config: cfg})
	require.ErrorIs(t, err, mq.ErrTopology)
	assert.ErrorContains(t, err, "dead-letter stream")
}

// config bounds mq.nats.shards by internal/mq's own bound, which it cannot
// import.
func TestMQNATSShards_BoundMatchesMQ(t *testing.T) {
	t.Parallel()
	assert.Equal(t, mq.MaxNATSShards, config.MaxNATSShards)
}
