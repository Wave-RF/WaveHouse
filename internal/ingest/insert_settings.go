package ingest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/observability"
)

// insertSettings go with every INSERT, where they win over the settings profile
// of the tenant's user. With the first seven, ClickHouse's success means it stored
// every row: the profile can give each a value under which ClickHouse answers 200
// and leaves rows out, or answers before it has stored them, and the worker acks
// on that answer. The last two are about how a batch is stored.
var insertSettings = map[string]string{
	// 1 merges INSERTs that arrive together, so one refused row fails the rows
	// of another worker's batch too.
	"async_insert": "0",
	// 0 answers before the rows of an async insert are stored. A table with
	// async_insert = 1 of its own has them whatever the line above says.
	"wait_for_async_insert": "1",
	// Rows that cannot be read, up to these, are left out.
	"input_format_allow_errors_num":   "0",
	"input_format_allow_errors_ratio": "0",
	// break leaves out what is not read at the profile's max_execution_time.
	"timeout_overflow_mode": "throw",
	// 1 can send the 200 before the INSERT has run.
	"send_progress_in_http_headers": "0",
	// One token for every INSERT makes each after the first a duplicate to a
	// table with block deduplication.
	"insert_deduplication_token": "",
	// One batch is stored as one block: both at ClickHouse's defaults, which
	// hold far more than a batch.
	"min_insert_block_size_rows":  "1048449",
	"min_insert_block_size_bytes": "268402944",
}

// runInBackground, on in the profile, has ClickHouse answer 200 before the
// INSERT has run. It goes with every INSERT as 0, but apart from
// insertSettings: an older ClickHouse refuses an INSERT that names it, and
// cannot run one in the background either (knowsBackground).
const runInBackground = "run_query_in_background"

// checkQuery is what askClickHouse sends.
const checkQuery = "SELECT 1"

const (
	// checkTimeout bounds a check whose INSERT has no time limit.
	checkTimeout = 30 * time.Second
	// backgroundMemory is how long a pool's ClickHouse is remembered to know
	// runInBackground or not, so it is asked about once a minute, and an
	// upgraded one is noticed.
	backgroundMemory = time.Minute
	// timeoutsPerWarning is how many flushes of a table in a row ClickHouse
	// has to stop at its time limit for each warning that names the setting.
	timeoutsPerWarning = 3
)

// ClickHouse exception codes the worker reads beyond chconn.Classify.
const (
	unknownSetting             int32 = 115
	timeoutExceeded            int32 = 159
	settingConstraintViolation int32 = 452
)

// errNotClickHouse is an answer without a header that ClickHouse sends with
// every answer: another server may have given it.
var errNotClickHouse = errors.New("the answer to a SELECT 1 has no X-ClickHouse-Query-Id or X-ClickHouse-Summary header, so no row is sent: something other than ClickHouse answers, or a proxy does not pass on ClickHouse's X-ClickHouse-* response headers")

// checkError is an answer to the check (askClickHouse) after which no INSERT is
// sent. It does not unwrap: an exception code in it is no verdict on a row, on
// the size of a batch or on a table, and class says what becomes of the rows.
type checkError struct {
	class chconn.Class
	error
}

// insertClass is chconn.Classify for the worker's INSERTs, with an unknown
// setting and a forbidden one as Denied: the settings are WaveHouse's own, so
// ClickHouse refuses every INSERT alike. That is for the operator to fix, not a
// verdict on a row, so the rows wait under the backoff and none is parked.
func insertClass(err error) chconn.Class {
	var check *checkError
	if errors.As(err, &check) {
		return check.class
	}
	if code, ok := chconn.ExceptionCode(err); ok && (code == unknownSetting || code == settingConstraintViolation) {
		return chconn.Denied
	}
	return chconn.Classify(err)
}

// askClickHouse sends t a SELECT 1 with runInBackground off, to learn before a
// row is sent whether ClickHouse answers there, and whether it knows the
// setting, in the database that the INSERTs name. After an INSERT it is too late
// to doubt the answer: ClickHouse may have stored the rows.
func (w *IngestWorker) askClickHouse(ctx context.Context, t chconn.Target, timeout time.Duration) (knows bool, err error) {
	header, err := w.send(ctx, t, url.Values{"database": {t.Database}, "query": {checkQuery}, runInBackground: {"0"}}, nil, timeout)
	var answer *chconn.HTTPError
	switch {
	case errors.As(err, &answer) && answer.Code == unknownSetting:
		return false, nil
	case err != nil && answer == nil: // no answer
		return false, err
	}
	if (answer == nil || answer.Code == 0) && header.Get("X-ClickHouse-Query-Id") == "" && header.Get("X-ClickHouse-Summary") == "" {
		err = errors.Join(errNotClickHouse, err)
	}
	if err == nil {
		return true, nil
	}
	class := insertClass(err)
	if class == chconn.Rejected {
		class = chconn.Unknown // no row was sent, so none is refused
	}
	return false, &checkError{class, err}
}

// knowsBackground reports whether t's ClickHouse knows runInBackground, as it
// said within the last minute, or says now: the flushes of a pool that find
// nothing remembered share one question, each for as long as its own ctx lasts.
// The question outlives the ctx of the flush that asked it, for the others.
func (w *IngestWorker) knowsBackground(ctx context.Context, t chconn.Target, timeout time.Duration) (bool, error) {
	pool := keyOf(t, "")
	answer := w.background.asking.DoChan(fmt.Sprintf("%q", pool), func() (any, error) {
		defer observability.Crash("ingest_worker")
		if knows, ok := w.background.remembered(pool, w.clock()); ok {
			return knows, nil
		}
		knows, err := w.askClickHouse(context.WithoutCancel(ctx), t, cmp.Or(timeout, checkTimeout))
		if err == nil {
			w.background.remember(pool, knows, w.clock())
		}
		return knows, err
	})
	select {
	case a := <-answer:
		knows, _ := a.Val.(bool)
		return knows, a.Err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// backgroundAnswers remembers for backgroundMemory whether each pool's
// ClickHouse knows runInBackground. Like the backoffs, it is bounded by the
// pools ever configured.
type backgroundAnswers struct {
	asking singleflight.Group
	mu     sync.Mutex
	m      map[poolKey]backgroundAnswer
}

type backgroundAnswer struct {
	knows bool
	until time.Time
}

func (b *backgroundAnswers) remember(k poolKey, knows bool, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.m == nil {
		b.m = make(map[poolKey]backgroundAnswer)
	}
	b.m[k] = backgroundAnswer{knows, now.Add(backgroundMemory)}
}

func (b *backgroundAnswers) remembered(k poolKey, now time.Time) (knows, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	a := b.m[k]
	return a.knows, now.Before(a.until)
}
