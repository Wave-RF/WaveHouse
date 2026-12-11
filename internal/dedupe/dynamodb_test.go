package dedupe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeDynamo answers each operation through its func, or with success when
// that is nil. The DynamoDB semantics themselves are tested against
// dynamodb-local (tests/integration); this is for the error paths it cannot
// produce.
type fakeDynamo struct {
	put      func(context.Context, *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error)
	batch    func(context.Context, *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error)
	del      func(context.Context, *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error)
	describe func() (*dynamodb.DescribeTableOutput, error)
	ttl      func() (*dynamodb.DescribeTimeToLiveOutput, error)
}

func (f *fakeDynamo) PutItem(ctx context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	if f.put == nil {
		return &dynamodb.PutItemOutput{}, nil
	}
	return f.put(ctx, in)
}

func (f *fakeDynamo) BatchWriteItem(ctx context.Context, in *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.batch == nil {
		return &dynamodb.BatchWriteItemOutput{}, nil
	}
	return f.batch(ctx, in)
}

func (f *fakeDynamo) DeleteItem(ctx context.Context, in *dynamodb.DeleteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.del == nil {
		return &dynamodb.DeleteItemOutput{}, nil
	}
	return f.del(ctx, in)
}

func (f *fakeDynamo) DescribeTable(context.Context, *dynamodb.DescribeTableInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	return f.describe()
}

func (f *fakeDynamo) DescribeTimeToLive(context.Context, *dynamodb.DescribeTimeToLiveInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTimeToLiveOutput, error) {
	return f.ttl()
}

func (f *fakeDynamo) CreateTable(context.Context, *dynamodb.CreateTableInput, ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	return nil, errors.New("not used")
}

func (f *fakeDynamo) UpdateTimeToLive(context.Context, *dynamodb.UpdateTimeToLiveInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateTimeToLiveOutput, error) {
	return nil, errors.New("not used")
}

func apiErr(code string, fault smithy.ErrorFault) error {
	return &smithy.GenericAPIError{Code: code, Message: "injected", Fault: fault}
}

func openFake(t *testing.T, f *fakeDynamo) (*Dynamo, Deduplicator) {
	t.Helper()
	return openFakeWith(t, f, DynamoConfig{Table: "dedupe"})
}

// openFakeWith opens tenant acme's store over a pk+sk table, so the fakes
// find the id at the end of sk.
func openFakeWith(t *testing.T, f *fakeDynamo, cfg DynamoConfig) (*Dynamo, Deduplicator) {
	t.Helper()
	d := newDynamo(f, cfg)
	d.tables[0].layout.Store(uint32(layoutPKSK))
	d.commitBackoff = func(int) time.Duration { return 0 }
	m := d.Tenant("acme")
	require.NoError(t, m.Apply(true))
	t.Cleanup(func() { _ = m.Close() })
	return d, m
}

func keys(ids ...string) []Key {
	out := make([]Key, len(ids))
	for i, id := range ids {
		out[i] = Key{Table: "events", ID: id}
	}
	return out
}

func TestClassify(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		err         error
		unavailable bool
	}{
		{"throttled", apiErr("ThrottlingException", smithy.FaultClient), true},
		{"over provisioned throughput", &types.ProvisionedThroughputExceededException{}, true},
		{"account request limit", apiErr("RequestLimitExceeded", smithy.FaultClient), true},
		{"internal error", &types.InternalServerError{}, true},
		{"unknown server fault", apiErr("Whatever", smithy.FaultServer), true},
		{"request timeout", apiErr("RequestTimeoutException", smithy.FaultClient), true},
		{"multi-region write conflict", &types.ReplicatedWriteConflictException{}, true},
		{"deadline", fmt.Errorf("op: %w", context.DeadlineExceeded), true},
		{"connection refused", &smithyhttp.RequestSendError{Err: &net.OpError{Op: "dial", Err: errors.New("refused")}}, true},
		{"missing table", &types.ResourceNotFoundException{}, false},
		{"access denied", apiErr("AccessDeniedException", smithy.FaultClient), false},
		{"validation", apiErr("ValidationException", smithy.FaultClient), false},
		{"caller went away", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := classify("put_item", tc.err)
			assert.ErrorIs(t, err, tc.err, "the cause stays reachable")
			assert.Equal(t, tc.unavailable, errors.Is(err, ErrUnavailable))
		})
	}
	assert.NoError(t, classify("put_item", nil))
	ccf := &types.ConditionalCheckFailedException{}
	assert.Same(t, error(ccf), classify("put_item", ccf), "a condition failure is an answer, not an error")
}

func TestDynamo_ReserveReadsTheHeldItem(t *testing.T) {
	t.Parallel()
	_, m := openFake(t, &fakeDynamo{put: func(_ context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		id := in.Item[attrSort].(*types.AttributeValueMemberS).Value
		switch id[len(id)-1] {
		case 'd':
			return nil, &types.ConditionalCheckFailedException{Item: map[string]types.AttributeValue{attrSort: in.Item[attrSort], attrState: &types.AttributeValueMemberN{Value: stateCommitted}}}
		case 'f':
			return nil, &types.ConditionalCheckFailedException{Item: map[string]types.AttributeValue{attrSort: in.Item[attrSort], attrState: &types.AttributeValueMemberN{Value: statePending}}}
		}
		assert.Equal(t, condReserve, aws.ToString(in.ConditionExpression))
		assert.Equal(t, types.ReturnValuesOnConditionCheckFailureAllOld, in.ReturnValuesOnConditionCheckFailure)
		return &dynamodb.PutItemOutput{}, nil
	}})
	claims, err := m.Reserve(t.Context(), keys("new", "old", "inf"), time.Minute)
	require.NoError(t, err)
	assert.Equal(t, []Status{Claimed, Duplicate, InFlight}, []Status{claims[0].Status, claims[1].Status, claims[2].Status})
	assert.Len(t, claims[0].Token, tokenBytes)
	assert.Empty(t, claims[1].Token)
}

// A pk+sk store whose table was replaced since Check by one keyed by pk
// alone meets another id's item under its pk, or one with no sk at all: it
// fails, never answering for an id it has not seen.
func TestDynamo_ReserveRefusesAnotherSortKey(t *testing.T) {
	t.Parallel()
	for _, sk := range []types.AttributeValue{&types.AttributeValueMemberS{Value: "events/other"}, nil} {
		_, m := openFake(t, &fakeDynamo{put: func(_ context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			held := maps.Clone(in.Item)
			held[attrState] = &types.AttributeValueMemberN{Value: stateCommitted}
			if sk == nil {
				delete(held, attrSort)
			} else {
				held[attrSort] = sk
			}
			return nil, &types.ConditionalCheckFailedException{Item: held}
		}})
		_, err := m.Reserve(t.Context(), keys("e1"), time.Minute)
		require.ErrorContains(t, err, "lost its sort key", "held sk %v", sk)
		assert.NotErrorIs(t, err, ErrUnavailable, "a configuration error, not worth retrying")
	}
}

// An SDK retry of a put whose first attempt was applied fails its condition
// on the put's own item: that is the caller's claim, not another request's.
func TestDynamo_RetriedPutKeepsItsOwnClaim(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	putTokens := map[string]string{}
	var released []string
	fake := &fakeDynamo{
		put: func(_ context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			id := idOf(in.Item[attrSort])
			mu.Lock()
			putTokens[id] = string(in.Item[attrToken].(*types.AttributeValueMemberB).Value)
			mu.Unlock()
			switch id {
			case "k0":
				return nil, &types.ConditionalCheckFailedException{Item: in.Item}
			case "k1":
				theirs := maps.Clone(in.Item)
				theirs[attrToken] = &types.AttributeValueMemberB{Value: []byte("theirs")}
				return nil, &types.ConditionalCheckFailedException{Item: theirs}
			}
			return nil, &types.InternalServerError{}
		},
		del: func(_ context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
			id := idOf(in.Key[attrSort])
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, putTokens[id], string(in.ExpressionAttributeValues[":tk"].(*types.AttributeValueMemberB).Value))
			released = append(released, id)
			return &dynamodb.DeleteItemOutput{}, nil
		},
	}
	_, m := openFakeWith(t, fake, DynamoConfig{Table: "dedupe", ReserveConcurrency: 1})

	claims, err := m.Reserve(t.Context(), keys("k0", "k1"), time.Minute)
	require.NoError(t, err)
	assert.Equal(t, []Status{Claimed, InFlight}, []Status{claims[0].Status, claims[1].Status}, "a pending item is InFlight only under another token")
	assert.Equal(t, putTokens["k0"], claims[0].Token)

	// k0 is sent and answered before k2 fails, so the undo owns it.
	_, err = m.Reserve(t.Context(), keys("k0", "k2"), time.Minute)
	require.ErrorIs(t, err, ErrUnavailable)
	mu.Lock()
	defer mu.Unlock()
	assert.Contains(t, released, "k0", "the failed Reserve's undo releases the retried put's own item")
}

func TestDynamo_FailedReserveReleasesEveryPutThatMayHaveLanded(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	putTokens := map[string]string{}
	var released []string
	_, m := openFake(t, &fakeDynamo{
		put: func(_ context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			id := in.Item[attrSort].(*types.AttributeValueMemberS).Value
			mu.Lock()
			putTokens[id] = string(in.Item[attrToken].(*types.AttributeValueMemberB).Value)
			mu.Unlock()
			switch id[len(id)-3:] {
			case "dup":
				return nil, &types.ConditionalCheckFailedException{Item: map[string]types.AttributeValue{attrSort: in.Item[attrSort], attrState: &types.AttributeValueMemberN{Value: stateCommitted}}}
			case "bad":
				return nil, &types.InternalServerError{}
			}
			return &dynamodb.PutItemOutput{}, nil
		},
		del: func(_ context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
			id := in.Key[attrSort].(*types.AttributeValueMemberS).Value
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, putTokens[id], string(in.ExpressionAttributeValues[":tk"].(*types.AttributeValueMemberB).Value), "released by the token it was put with")
			released = append(released, id[len(id)-3:])
			return &dynamodb.DeleteItemOutput{}, nil
		},
	})
	_, err := m.Reserve(t.Context(), keys("ok1", "dup", "bad", "ok2"), time.Minute)
	require.ErrorIs(t, err, ErrUnavailable)
	var sent []string
	for id := range putTokens {
		if id[len(id)-3:] != "dup" {
			sent = append(sent, id[len(id)-3:])
		}
	}
	assert.ElementsMatch(t, sent, released, "every sent put but the duplicate, which was never ours")
	assert.Contains(t, released, "bad", "the failed put may have landed")
}

func TestDynamo_CommitRetriesUnprocessedItems(t *testing.T) {
	t.Parallel()
	var calls atomic.Int64
	var mu sync.Mutex
	written := map[string]int{}
	heldBack := map[string]bool{}
	_, m := openFake(t, &fakeDynamo{batch: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
		calls.Add(1)
		reqs := in.RequestItems["dedupe"]
		assert.LessOrEqual(t, len(reqs), batchWriteMax)
		// Leave the last item of every call unprocessed once.
		mu.Lock()
		defer mu.Unlock()
		var left []types.WriteRequest
		for i, r := range reqs {
			sk := r.PutRequest.Item[attrSort].(*types.AttributeValueMemberS).Value
			assert.Equal(t, stateCommitted, r.PutRequest.Item[attrState].(*types.AttributeValueMemberN).Value)
			assert.Contains(t, r.PutRequest.Item, attrExpiry)
			if i == len(reqs)-1 && !heldBack[sk] && len(reqs) > 1 {
				heldBack[sk] = true
				left = append(left, r)
				continue
			}
			written[sk]++
		}
		return &dynamodb.BatchWriteItemOutput{UnprocessedItems: map[string][]types.WriteRequest{"dedupe": left}}, nil
	}})
	ids := make([]string, 60)
	for i := range ids {
		ids[i] = fmt.Sprint(i)
	}
	claims := make([]Claim, 0, len(ids)+1)
	for _, k := range keys(ids...) {
		claims = append(claims, Claim{Key: k, Status: Claimed, Token: "t"})
	}
	claims = append(claims, claims[0])
	require.NoError(t, m.Commit(t.Context(), claims, time.Hour))
	assert.Len(t, written, 60, "a key handed over twice is written once")
	for sk, n := range written {
		assert.Equal(t, 1, n, "%q", sk)
	}
	assert.Equal(t, int64(6), calls.Load(), "3 chunks, each retried once")
}

func TestDynamo_CommitGivesUpOnItemsThatStayUnprocessed(t *testing.T) {
	t.Parallel()
	_, m := openFake(t, &fakeDynamo{batch: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
		return &dynamodb.BatchWriteItemOutput{UnprocessedItems: in.RequestItems}, nil
	}})
	err := m.Commit(t.Context(), []Claim{{Key: keys("a")[0], Status: Claimed, Token: "t"}}, 0)
	require.ErrorIs(t, err, ErrUnavailable)
}

// DynamoDB answers a BatchWriteItem it processed none of with a throttle,
// not with every item unprocessed: the chunk gets the same rounds either way.
func TestDynamo_CommitRetriesAFailedBatch(t *testing.T) {
	t.Parallel()
	throttle := &types.ProvisionedThroughputExceededException{}
	for _, tc := range []struct {
		name        string
		fails       int
		err         error
		calls       int64
		committed   bool
		unavailable bool
	}{
		{"throttled, then through", 3, throttle, 4, true, false},
		{"throttled every round", 1 << 10, throttle, commitRounds, false, true},
		{"timed out, then through", 1, fmt.Errorf("op: %w", context.DeadlineExceeded), 2, true, false},
		{"a configuration bug is final", 1 << 10, &types.ResourceNotFoundException{}, 1, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int64
			_, m := openFake(t, &fakeDynamo{batch: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
				assert.Len(t, in.RequestItems["dedupe"], 2, "the whole batch, every round")
				if calls.Add(1) <= int64(tc.fails) {
					return nil, tc.err
				}
				return &dynamodb.BatchWriteItemOutput{}, nil
			}})
			var claims []Claim
			for _, k := range keys("a", "b") {
				claims = append(claims, Claim{Key: k, Status: Claimed, Token: "t"})
			}
			err := m.Commit(t.Context(), claims, 0)
			assert.Equal(t, tc.calls, calls.Load())
			if tc.committed {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.err, "the last round's cause is kept")
			assert.Equal(t, tc.unavailable, errors.Is(err, ErrUnavailable))
		})
	}
}

func TestDynamo_ReleaseTreatsAFailedConditionAsDone(t *testing.T) {
	t.Parallel()
	_, m := openFake(t, &fakeDynamo{del: func(_ context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
		assert.Equal(t, condRelease, aws.ToString(in.ConditionExpression))
		id := in.Key[attrSort].(*types.AttributeValueMemberS).Value
		if id[len(id)-1] == 'x' {
			return nil, &types.ResourceNotFoundException{}
		}
		return nil, &types.ConditionalCheckFailedException{}
	}})
	claim := func(id string) []Claim { return []Claim{{Key: keys(id)[0], Status: Claimed, Token: "t"}} }
	require.NoError(t, m.Release(t.Context(), claim("gone")))
	err := m.Release(t.Context(), claim("x"))
	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrUnavailable))
}

func TestDynamo_BreakerShortCircuitsReserve(t *testing.T) {
	t.Parallel()
	var puts atomic.Int64
	var down atomic.Bool
	down.Store(true)
	d, m := openFake(t, &fakeDynamo{put: func(context.Context, *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		puts.Add(1)
		if down.Load() {
			return nil, &types.ProvisionedThroughputExceededException{}
		}
		return &dynamodb.PutItemOutput{}, nil
	}})
	now := time.Unix(1_000_000, 0)
	var clock sync.Mutex
	d.tables[0].breaker.now = func() time.Time { clock.Lock(); defer clock.Unlock(); return now }
	for range breakerTrips {
		_, err := m.Reserve(t.Context(), keys("a"), time.Minute)
		require.ErrorIs(t, err, ErrUnavailable)
	}
	_, err := m.Reserve(t.Context(), keys("a"), time.Minute)
	require.ErrorIs(t, err, errBreakerOpen)
	assert.Equal(t, int64(breakerTrips), puts.Load(), "the open breaker sent nothing")

	down.Store(false)
	clock.Lock()
	now = now.Add(breakerCool)
	clock.Unlock()
	c, err := m.Reserve(t.Context(), keys("a"), time.Minute)
	require.NoError(t, err, "it closes after the cool-down")
	assert.Equal(t, Claimed, c[0].Status)
}

func TestBreaker_FailuresSpreadOutDoNotTrip(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_000_000, 0)
	b := newBreaker(func() time.Time { return now })
	fail := fmt.Errorf("%w: x", ErrUnavailable)
	for range 3 * breakerTrips {
		b.record(fail)
		now = now.Add(breakerWindow/(breakerTrips-1) + time.Millisecond)
	}
	require.NoError(t, b.allow())
	now = now.Add(2 * breakerWindow)
	for range breakerTrips - 1 {
		b.record(fail)
	}
	b.record(nil)
	b.record(fail)
	require.NoError(t, b.allow(), "a success resets the count")
}

// describeTable is a DescribeTable answer with keys, each "name:HASH" or
// "name:RANGE", and attribute definitions, each "name:S" (or N, B).
func describeTable(keys []string, attrs ...string) *dynamodb.DescribeTableOutput {
	t := &types.TableDescription{}
	for _, k := range keys {
		name, kind, _ := strings.Cut(k, ":")
		t.KeySchema = append(t.KeySchema, types.KeySchemaElement{AttributeName: aws.String(name), KeyType: types.KeyType(kind)})
	}
	for _, a := range attrs {
		name, kind, _ := strings.Cut(a, ":")
		t.AttributeDefinitions = append(t.AttributeDefinitions, types.AttributeDefinition{AttributeName: aws.String(name), AttributeType: types.ScalarAttributeType(kind)})
	}
	return &dynamodb.DescribeTableOutput{Table: t}
}

func TestDynamo_Check(t *testing.T) {
	t.Parallel()
	ttlOn := &dynamodb.DescribeTimeToLiveOutput{TimeToLiveDescription: &types.TimeToLiveDescription{
		AttributeName: aws.String("ex"), TimeToLiveStatus: types.TimeToLiveStatusEnabled,
	}}
	check := func(table *dynamodb.DescribeTableOutput, ttl *dynamodb.DescribeTimeToLiveOutput, ttlErr error) (layout, error) {
		f := &fakeDynamo{
			describe: func() (*dynamodb.DescribeTableOutput, error) { return table, nil },
			ttl:      func() (*dynamodb.DescribeTimeToLiveOutput, error) { return ttl, ttlErr },
		}
		d := newDynamo(f, DynamoConfig{Table: "dedupe"})
		err := d.Check(t.Context())
		return layout(d.tables[0].layout.Load()), err
	}
	pkOnly := describeTable([]string{"pk:HASH"}, "pk:S")
	for _, tc := range []struct {
		name  string
		table *dynamodb.DescribeTableOutput
		want  layout
	}{
		{"pk alone", pkOnly, layoutPK},
		{"pk and sk", describeTable([]string{"pk:HASH", "sk:RANGE"}, "pk:S", "sk:S"), layoutPKSK},
		{"sk listed first", describeTable([]string{"sk:RANGE", "pk:HASH"}, "sk:S", "pk:S"), layoutPKSK},
	} {
		got, err := check(tc.table, ttlOn, nil)
		require.NoError(t, err, tc.name)
		assert.Equal(t, tc.want, got, tc.name)
	}
	for _, tc := range []struct {
		name, msg string
		table     *dynamodb.DescribeTableOutput
	}{
		{"pk as a sort key", "key schema", describeTable([]string{"pk:RANGE"}, "pk:S")},
		{"sk alone", "key schema", describeTable([]string{"sk:HASH"}, "sk:S")},
		{"another sort key", "key schema", describeTable([]string{"pk:HASH", "id:RANGE"}, "pk:S", "id:S")},
		{"the keys swapped", "key schema", describeTable([]string{"sk:HASH", "pk:RANGE"}, "pk:S", "sk:S")},
		{"binary pk", "pk must be a string", describeTable([]string{"pk:HASH"}, "pk:B")},
		{"numeric sk", "sk must be a string", describeTable([]string{"pk:HASH", "sk:RANGE"}, "pk:S", "sk:N")},
	} {
		got, err := check(tc.table, ttlOn, nil)
		require.ErrorContains(t, err, tc.msg, tc.name)
		assert.NotErrorIs(t, err, ErrUnavailable, "%s: a misconfigured table", tc.name)
		assert.Equal(t, layoutUnchecked, got, tc.name)
	}

	_, err := check(pkOnly, &dynamodb.DescribeTimeToLiveOutput{}, nil)
	require.NoError(t, err, "no TTL is a warning")
	got, err := check(pkOnly, nil, &types.InternalServerError{})
	require.ErrorIs(t, err, ErrUnavailable)
	assert.Equal(t, layoutUnchecked, got, "a check that failed records no layout")
}

// A store opens only once Check has read the layout: keys for the wrong one
// would be refused, or, put into a pk table, share one item per bucket.
func TestDynamo_StoreWaitsForCheck(t *testing.T) {
	t.Parallel()
	d := newDynamo(&fakeDynamo{
		describe: func() (*dynamodb.DescribeTableOutput, error) {
			return describeTable([]string{"pk:HASH", "sk:RANGE"}, "pk:S", "sk:S"), nil
		},
		ttl: func() (*dynamodb.DescribeTimeToLiveOutput, error) { return &dynamodb.DescribeTimeToLiveOutput{}, nil },
	}, DynamoConfig{Table: "dedupe"})
	m := d.Tenant("acme")
	require.ErrorIs(t, m.Apply(true), ErrUnavailable)
	_, err := m.Reserve(t.Context(), keys("e1"), time.Minute)
	require.ErrorIs(t, err, ErrUnavailable, "fails closed")

	require.NoError(t, d.Check(t.Context()))
	require.NoError(t, m.Apply(true))
	claims, err := m.Reserve(t.Context(), keys("e1"), time.Minute)
	require.NoError(t, err)
	assert.Equal(t, Claimed, claims[0].Status)
}

// Reserve, Commit and Release all address the item the layout names: pk
// from AppendKey alone, or pk and sk from PartitionedKey.
func TestDynamo_ItemKeyFollowsTheLayout(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		layout layout
		want   map[string]string
	}{
		{layoutPK, map[string]string{"pk": "acme/events/e1"}},
		{layoutPKSK, map[string]string{"pk": "acme/events/36", "sk": "e1"}},
	} {
		t.Run(tc.layout.String(), func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			got := map[string]map[string]string{}
			record := func(op string, item map[string]types.AttributeValue) {
				mu.Lock()
				defer mu.Unlock()
				k := map[string]string{}
				for _, name := range []string{attrKey, attrSort} {
					if v, ok := item[name]; ok {
						k[name] = v.(*types.AttributeValueMemberS).Value
					}
				}
				got[op] = k
			}
			d := newDynamo(&fakeDynamo{
				put: func(_ context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
					record("put", in.Item)
					return &dynamodb.PutItemOutput{}, nil
				},
				batch: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
					record("batch", in.RequestItems["dedupe"][0].PutRequest.Item)
					return &dynamodb.BatchWriteItemOutput{}, nil
				},
				del: func(_ context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
					record("delete", in.Key)
					return &dynamodb.DeleteItemOutput{}, nil
				},
			}, DynamoConfig{Table: "dedupe"})
			d.tables[0].layout.Store(uint32(tc.layout))
			m := d.Tenant("acme")
			require.NoError(t, m.Apply(true))
			claims, err := m.Reserve(t.Context(), keys("e1"), time.Minute)
			require.NoError(t, err)
			require.NoError(t, m.Commit(t.Context(), claims, 0))
			require.NoError(t, m.Release(t.Context(), claims))
			assert.Equal(t, map[string]map[string]string{"put": tc.want, "batch": tc.want, "delete": tc.want}, got)
		})
	}
}

func TestDynamo_Config(t *testing.T) {
	t.Parallel()
	c := DynamoConfig{}.withDefaults()
	assert.Equal(t, DynamoConfig{Shards: 1, Timeout: 250 * time.Millisecond, MaxAttempts: 3, RetryMode: "standard", ReserveConcurrency: 64}, c)
	assert.Equal(t, []string{"dedupe"}, DynamoConfig{Table: "dedupe"}.TableNames(), "one shard: the table as named")
	assert.Equal(t, []string{"dedupe"}, DynamoConfig{Table: "dedupe", Shards: 1}.TableNames())
	assert.Equal(t, []string{"dedupe-0", "dedupe-1", "dedupe-2"}, DynamoConfig{Table: "dedupe", Shards: 3}.TableNames())
	for _, mode := range []string{"standard", "adaptive"} {
		r, err := newRetryer(DynamoConfig{RetryMode: mode, MaxAttempts: 4})
		require.NoError(t, err)
		assert.Equal(t, 4, r().MaxAttempts())
	}
	_, err := newRetryer(DynamoConfig{RetryMode: "legacy"})
	require.Error(t, err)

	_, err = NewDynamo(t.Context(), DynamoConfig{})
	require.ErrorContains(t, err, "table is required")
	_, err = NewDynamo(t.Context(), DynamoConfig{Table: "t", RetryMode: "legacy"})
	require.Error(t, err)
	d, err := NewDynamo(t.Context(), DynamoConfig{Table: "t", Region: "us-east-1"})
	require.NoError(t, err)
	require.ErrorIs(t, d.CreateTable(t.Context()), ErrCreateTableNeedsEndpoint, "never against real AWS")
}

func TestFullJitter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		attempt int
		most    time.Duration
	}{
		{-1, 10 * time.Millisecond},
		{0, 10 * time.Millisecond},
		{2, 40 * time.Millisecond},
		{3, 50 * time.Millisecond},
		{1 << 20, 50 * time.Millisecond},
	} {
		seen := map[time.Duration]bool{}
		for range 200 {
			d := fullJitter(10*time.Millisecond, 50*time.Millisecond, tc.attempt)
			assert.GreaterOrEqual(t, d, time.Duration(0))
			assert.LessOrEqual(t, d, tc.most, "attempt %d", tc.attempt)
			seen[d] = true
		}
		assert.Greater(t, len(seen), 1, "attempt %d: jittered, not a fixed wait", tc.attempt)
	}
	assert.Zero(t, fullJitter(10*time.Millisecond, 0, 3))
}

// Whatever the Timeout and MaxAttempts, the SDK's retries of one call wait
// at most half the Timeout between them.
func TestRetryBackoff_FitsTheTimeout(t *testing.T) {
	t.Parallel()
	for _, cfg := range []DynamoConfig{
		{},
		{MaxAttempts: 10},
		{Timeout: 5 * time.Second, MaxAttempts: 2},
		{Timeout: 40 * time.Millisecond, MaxAttempts: 5},
	} {
		cfg = cfg.withDefaults()
		r, err := newRetryer(cfg)
		require.NoError(t, err)
		retryer := r()
		var worst time.Duration
		// The SDK numbers a call's retries from 1 (from 0 under its 2026
		// retry behaviour); the later ones are the longer.
		for attempt := 1; attempt < cfg.MaxAttempts; attempt++ {
			var most time.Duration
			seen := map[time.Duration]bool{}
			for range 500 {
				d, err := retryer.RetryDelay(attempt, nil)
				require.NoError(t, err)
				most = max(most, d)
				seen[d] = true
			}
			assert.Greater(t, len(seen), 1, "retries are jittered, not in lockstep")
			worst += most
		}
		assert.LessOrEqual(t, worst, cfg.Timeout/2, "%+v", cfg)
	}
}

func TestDynamo_CommitBackoffIsJittered(t *testing.T) {
	t.Parallel()
	d := newDynamo(&fakeDynamo{}, DynamoConfig{Table: "dedupe"})
	for attempt := range commitRounds {
		seen := map[time.Duration]bool{}
		for range 200 {
			w := d.commitBackoff(attempt)
			assert.LessOrEqual(t, w, commitCeiling)
			seen[w] = true
		}
		assert.Greater(t, len(seen), 1, "round %d", attempt)
	}
}

// throttledHTTP answers every request with a DynamoDB throttle, counting
// the PutItems.
type throttledHTTP struct{ puts atomic.Int64 }

func (h *throttledHTTP) Do(r *http.Request) (*http.Response, error) {
	if r.Header.Get("X-Amz-Target") == "DynamoDB_20120810.PutItem" {
		h.puts.Add(1)
	}
	body := `{"__type":"com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException","message":"injected"}`
	return &http.Response{
		StatusCode: http.StatusBadRequest,
		Header:     http.Header{"Content-Type": {"application/x-amz-json-1.0"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}, nil
}

// Through the real SDK stack at the default Timeout and MaxAttempts: a
// throttled put is retried until its attempts run out, inside the call's
// deadline, so the Reserve fails with the throttle as its cause. The deadline
// is read from the error, never from the wall clock, which a loaded machine
// stretches past it around the call.
func TestDynamo_ThrottledCallEndsOnItsLastAttempt(t *testing.T) {
	t.Parallel()
	h := &throttledHTTP{}
	d, err := NewDynamo(t.Context(), DynamoConfig{Table: "dedupe", Region: "us-east-1", Endpoint: "http://dynamodb.invalid"},
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("k", "s", "")),
		config.WithHTTPClient(h))
	require.NoError(t, err)
	d.tables[0].layout.Store(uint32(layoutPKSK))
	m := d.Tenant("acme")
	require.NoError(t, m.Apply(true))
	calls := breakerTrips - 1
	for range calls {
		_, err := m.Reserve(t.Context(), keys("a"), time.Minute)
		require.ErrorIs(t, err, ErrUnavailable)
		var maxed *retry.MaxAttemptsError
		require.ErrorAs(t, err, &maxed, "the attempts ran out, not the deadline")
		var throttled *types.ProvisionedThroughputExceededException
		require.ErrorAs(t, err, &throttled)
		require.NotErrorIs(t, err, context.DeadlineExceeded)
	}
	assert.Equal(t, int64(calls*d.cfg.MaxAttempts), h.puts.Load())
}

// Each shard's table has a client of its own, and so a retryer of its own:
// the adaptive retryer slows the calls of a client it has seen throttled, and
// one table's throttling must not slow another table's calls.
func TestNewDynamo_EachTableHasItsOwnRetryer(t *testing.T) {
	t.Parallel()
	d, err := NewDynamo(t.Context(), DynamoConfig{Table: "dedupe", Region: "us-east-1", Shards: 3, RetryMode: "adaptive"})
	require.NoError(t, err)
	require.Len(t, d.tables, 3)
	seen := map[aws.Retryer]bool{}
	for _, tbl := range d.tables {
		r := tbl.api.(*dynamodb.Client).Options().Retryer
		require.NotNil(t, r)
		assert.False(t, seen[r], "table %s shares a retryer", tbl.name)
		seen[r] = true
	}
}

// The check gives each table a deadline of its own: with many shards, tables
// that each answer in time are all read, however long they take together.
func TestDynamo_CheckGivesEachTableItsOwnDeadline(t *testing.T) {
	t.Parallel()
	f := &slowDescribe{wait: 60 * time.Millisecond, fakeDynamo: fakeDynamo{ttl: func() (*dynamodb.DescribeTimeToLiveOutput, error) {
		return &dynamodb.DescribeTimeToLiveOutput{}, nil
	}}}
	// A table's deadline is 200ms, and the four tables, read one at a time
	// here, take 240ms together: read at once they would pass under a
	// deadline they shared, too.
	d := newDynamo(f, DynamoConfig{Table: "dedupe", Shards: 4, Timeout: 20 * time.Millisecond, ReserveConcurrency: 1})
	require.NoError(t, d.Check(t.Context()))
	assert.NoError(t, d.Tenant("acme").Apply(true))
}

// Tables that do not answer are waited for together, not in turn: the check
// of many of them takes about one table's deadline.
func TestDynamo_CheckWaitsForUnansweringTablesTogether(t *testing.T) {
	t.Parallel()
	f := &slowDescribe{wait: time.Hour}
	d := newDynamo(f, DynamoConfig{Table: "dedupe", Shards: 16, Timeout: 20 * time.Millisecond})
	start := time.Now()
	require.Error(t, d.Check(t.Context()))
	assert.Less(t, time.Since(start), 8*200*time.Millisecond, "sixteen deadlines of 200ms in turn would be 3.2s")
}

// slowDescribe answers DescribeTable after wait, or with the context's error
// if that ends first.
type slowDescribe struct {
	fakeDynamo
	wait time.Duration
}

func (f *slowDescribe) DescribeTable(ctx context.Context, _ *dynamodb.DescribeTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(f.wait):
		return describeTable([]string{"pk:HASH", "sk:RANGE"}, "pk:S", "sk:S"), nil
	}
}

// The idle pool holds a connection for every call one Reserve can have in
// flight, so a wide Reserve reuses them rather than dial; an HTTP client in
// extra (TestDynamo_ThrottledCallEndsOnItsLastAttempt's) replaces it.
func TestNewDynamo_SizesTheIdlePool(t *testing.T) {
	t.Parallel()
	for _, n := range []int{0, 4, 8, 200} {
		d, err := NewDynamo(t.Context(), DynamoConfig{Table: "dedupe", Region: "us-east-1", ReserveConcurrency: n})
		require.NoError(t, err)
		client, ok := d.tables[0].api.(*dynamodb.Client).Options().HTTPClient.(*awshttp.BuildableClient)
		require.True(t, ok)
		tr := client.GetTransport()
		assert.GreaterOrEqual(t, tr.MaxIdleConnsPerHost, d.cfg.ReserveConcurrency, "ReserveConcurrency %d", n)
		assert.GreaterOrEqual(t, tr.MaxIdleConns, d.cfg.ReserveConcurrency, "ReserveConcurrency %d", n)
		assert.GreaterOrEqual(t, tr.MaxIdleConnsPerHost, awshttp.DefaultHTTPTransportMaxIdleConnsPerHost, "never below the SDK's default: ReserveConcurrency %d", n)
		assert.GreaterOrEqual(t, tr.MaxIdleConns, awshttp.DefaultHTTPTransportMaxIdleConns, "ReserveConcurrency %d", n)
	}
}

func TestExpiresAt(t *testing.T) {
	t.Parallel()
	base := time.Unix(100, 0)
	assert.Equal(t, int64(101), expiresAt(base, time.Second))
	assert.Equal(t, int64(102), expiresAt(base, 1500*time.Millisecond), "rounded up: never ends early")
	assert.Equal(t, int64(102), expiresAt(base.Add(time.Nanosecond), time.Second))
}

func idOf(av types.AttributeValue) string {
	s := av.(*types.AttributeValueMemberS).Value
	return s[len(s)-2:]
}

func TestDynamo_CommitAttemptsEveryChunk(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	written := 0
	_, m := openFakeWith(t, &fakeDynamo{batch: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
		reqs := in.RequestItems["dedupe"]
		if idOf(reqs[0].PutRequest.Item[attrSort]) == "00" {
			return nil, &types.InternalServerError{}
		}
		mu.Lock()
		written += len(reqs)
		mu.Unlock()
		return &dynamodb.BatchWriteItemOutput{}, nil
	}}, DynamoConfig{Table: "dedupe", ReserveConcurrency: 1})
	var claims []Claim
	for i := range 3 * batchWriteMax {
		claims = append(claims, Claim{Key: keys(fmt.Sprintf("%02d", i))[0], Status: Claimed, Token: "t"})
	}
	require.ErrorIs(t, m.Commit(t.Context(), claims, 0), ErrUnavailable)
	assert.Equal(t, 2*batchWriteMax, written, "a failed chunk does not cancel the others: their records are published")
}

// A caller that cancels mid-Reserve (a client disconnecting) leaves nothing
// claimed. The fake applies a put after a delay whatever the caller does, as
// DynamoDB applies a request already on the wire, so a put abandoned on the
// cancel would land after its release and hold its id for the lease. No
// put applies before the cancel, so neither case depends on timing.
func TestDynamo_CallerCancelLeavesNothingClaimed(t *testing.T) {
	t.Parallel()
	t.Run("a put still unsent", func(t *testing.T) {
		t.Parallel()
		assertCancelLeavesNothing(t, keys("k0", "k1", "k2"))
	})
	t.Run("every put sent", func(t *testing.T) {
		t.Parallel()
		assertCancelLeavesNothing(t, keys("k0", "k1"))
	})
}

// assertCancelLeavesNothing cancels a Reserve of ks once two puts are sent.
func assertCancelLeavesNothing(t *testing.T, ks []Key) {
	t.Helper()
	var (
		mu      sync.Mutex
		table   = map[string]string{}
		sent    []string
		applies sync.WaitGroup
	)
	started := make(chan struct{}, 2)
	cancelled := make(chan struct{})
	_, m := openFakeWith(t, &fakeDynamo{
		put: func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			id := idOf(in.Item[attrSort])
			tk := string(in.Item[attrToken].(*types.AttributeValueMemberB).Value)
			mu.Lock()
			sent = append(sent, id)
			mu.Unlock()
			applied := make(chan struct{})
			applies.Go(func() {
				<-cancelled
				time.Sleep(5 * time.Millisecond) // lands after the caller left
				mu.Lock()
				table[id] = tk
				mu.Unlock()
				close(applied)
			})
			started <- struct{}{}
			select {
			case <-applied:
				return &dynamodb.PutItemOutput{}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
		del: func(_ context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
			id := idOf(in.Key[attrSort])
			tk := string(in.ExpressionAttributeValues[":tk"].(*types.AttributeValueMemberB).Value)
			mu.Lock()
			defer mu.Unlock()
			if table[id] != tk {
				return nil, &types.ConditionalCheckFailedException{}
			}
			delete(table, id)
			return &dynamodb.DeleteItemOutput{}, nil
		},
	}, DynamoConfig{Table: "dedupe", ReserveConcurrency: 2})
	ctx, cancel := context.WithCancel(t.Context())
	go func() { <-started; <-started; cancel(); close(cancelled) }()
	_, err := m.Reserve(ctx, ks, time.Minute)
	require.ErrorIs(t, err, context.Canceled)
	applies.Wait()
	mu.Lock()
	defer mu.Unlock()
	assert.Len(t, sent, 2, "a put not yet sent is skipped")
	assert.Empty(t, table, "every applied put was released")
}

func TestDynamo_ReleaseAttemptsEveryClaim(t *testing.T) {
	t.Parallel()
	var deletes atomic.Int64
	_, m := openFakeWith(t, &fakeDynamo{del: func(_ context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
		deletes.Add(1)
		if idOf(in.Key[attrSort]) == "k0" {
			return nil, &types.ProvisionedThroughputExceededException{}
		}
		return &dynamodb.DeleteItemOutput{}, nil
	}}, DynamoConfig{Table: "dedupe", ReserveConcurrency: 1})
	var claims []Claim
	for _, k := range keys("k0", "k1", "k2", "k3") {
		claims = append(claims, Claim{Key: k, Status: Claimed, Token: "t"})
	}
	require.ErrorIs(t, m.Release(t.Context(), claims), ErrUnavailable)
	assert.Equal(t, int64(4), deletes.Load())
}

// One throttled put in a multi-key Reserve: the unsent puts are never sent,
// and a sibling already sent runs to its answer before the undo releases it,
// so a sibling's failure never lets a put land after its own release.
func TestDynamo_FailedMultiKeyReserve(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var put, released []string
	landed := map[string]bool{}
	_, m := openFakeWith(t, &fakeDynamo{
		put: func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			id := idOf(in.Item[attrSort])
			mu.Lock()
			put = append(put, id)
			mu.Unlock()
			if id == "k0" {
				return nil, &types.ProvisionedThroughputExceededException{}
			}
			time.Sleep(20 * time.Millisecond)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			mu.Lock()
			landed[id] = true
			mu.Unlock()
			return &dynamodb.PutItemOutput{}, nil
		},
		del: func(_ context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
			id := idOf(in.Key[attrSort])
			mu.Lock()
			defer mu.Unlock()
			released = append(released, id)
			if id != "k0" && !landed[id] {
				t.Errorf("%s released before its put answered", id)
			}
			return &dynamodb.DeleteItemOutput{}, nil
		},
	}, DynamoConfig{Table: "dedupe", ReserveConcurrency: 2})
	ks := keys("k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7")
	_, err := m.Reserve(t.Context(), ks, time.Minute)
	require.ErrorIs(t, err, ErrUnavailable)
	mu.Lock()
	defer mu.Unlock()
	assert.ElementsMatch(t, put, released, "exactly the sent puts are released")
	assert.Less(t, len(put), len(ks), "unsent puts were never sent")
}

// tablesIn is two of acme's tables that ShardOf places in different shards
// of n.
func tablesIn(t *testing.T, n int) (a, b string) {
	t.Helper()
	a = "t0"
	for i := 1; i < 1000; i++ {
		if b = "t" + strconv.Itoa(i); ShardOf("acme", b, n) != ShardOf("acme", a, n) {
			return a, b
		}
	}
	t.Fatal("no two tables in different shards")
	return "", ""
}

// With more than one shard every call goes to the table of its key's shard:
// the reserve, the commit's batch (a batch names one table) and the release.
func TestDynamo_EachShardHasItsTable(t *testing.T) {
	t.Parallel()
	const shards = 4
	a, b := tablesIn(t, shards)
	want := map[string]string{
		a: "dedupe-" + strconv.Itoa(ShardOf("acme", a, shards)),
		b: "dedupe-" + strconv.Itoa(ShardOf("acme", b, shards)),
	}
	var mu sync.Mutex
	puts, batches, dels := map[string]int{}, map[string]int{}, map[string]int{}
	d := newDynamo(&fakeDynamo{
		put: func(_ context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			mu.Lock()
			defer mu.Unlock()
			puts[*in.TableName]++
			return &dynamodb.PutItemOutput{}, nil
		},
		batch: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			mu.Lock()
			defer mu.Unlock()
			require.Len(t, in.RequestItems, 1, "a batch names one table")
			for name, writes := range in.RequestItems {
				batches[name] += len(writes)
			}
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
		del: func(_ context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
			mu.Lock()
			defer mu.Unlock()
			dels[*in.TableName]++
			return &dynamodb.DeleteItemOutput{}, nil
		},
	}, DynamoConfig{Table: "dedupe", Shards: shards})
	m := d.Tenant("acme")
	require.ErrorIs(t, m.Apply(true), ErrUnavailable, "no table checked yet")
	for _, tbl := range d.tables[:shards-1] {
		tbl.layout.Store(uint32(layoutPKSK))
	}
	require.ErrorIs(t, m.Apply(true), ErrUnavailable, "one table still unchecked")
	d.tables[shards-1].layout.Store(uint32(layoutPKSK))
	require.NoError(t, m.Apply(true))
	t.Cleanup(func() { _ = m.Close() })

	ks := []Key{{Table: a, ID: "1"}, {Table: a, ID: "2"}, {Table: b, ID: "1"}}
	claims, err := m.Reserve(t.Context(), ks, time.Minute)
	require.NoError(t, err)
	require.NoError(t, m.Commit(t.Context(), claims[:2], time.Hour))
	require.NoError(t, m.Release(t.Context(), claims[2:]))
	assert.Equal(t, map[string]int{want[a]: 2, want[b]: 1}, puts)
	assert.Equal(t, map[string]int{want[a]: 2}, batches)
	assert.Equal(t, map[string]int{want[b]: 1}, dels)
}

// A table that keeps failing trips its own breaker and no other's: a slow
// table holds back its shard alone.
func TestDynamo_BreakerIsPerTable(t *testing.T) {
	t.Parallel()
	const shards = 2
	a, b := tablesIn(t, shards)
	bad := "dedupe-" + strconv.Itoa(ShardOf("acme", a, shards))
	var puts atomic.Int64
	d := newDynamo(&fakeDynamo{
		put: func(_ context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			puts.Add(1)
			if *in.TableName == bad {
				return nil, apiErr("ProvisionedThroughputExceededException", smithy.FaultServer)
			}
			return &dynamodb.PutItemOutput{}, nil
		},
	}, DynamoConfig{Table: "dedupe", Shards: shards})
	for _, tbl := range d.tables {
		tbl.layout.Store(uint32(layoutPKSK))
	}
	m := d.Tenant("acme")
	require.NoError(t, m.Apply(true))
	t.Cleanup(func() { _ = m.Close() })

	for range breakerTrips {
		_, err := m.Reserve(t.Context(), []Key{{Table: a, ID: "x"}}, time.Minute)
		require.ErrorIs(t, err, ErrUnavailable)
	}
	before := puts.Load()
	_, err := m.Reserve(t.Context(), []Key{{Table: a, ID: "y"}}, time.Minute)
	require.ErrorIs(t, err, ErrUnavailable)
	assert.Equal(t, before, puts.Load(), "the failing table's breaker is open: no call is made")

	claims, err := m.Reserve(t.Context(), []Key{{Table: b, ID: "y"}}, time.Minute)
	require.NoError(t, err, "the other shard's table is not held back")
	assert.Equal(t, Claimed, claims[0].Status)
}

// Check reads every shard's table and reports each one that fails; the store
// opens only once all of them have passed.
func TestDynamo_CheckReadsEveryTable(t *testing.T) {
	t.Parallel()
	var (
		mu        sync.Mutex // the tables are checked together
		described []string
	)
	missing := "dedupe-1"
	f := &checkFake{fakeDynamo: fakeDynamo{ttl: func() (*dynamodb.DescribeTimeToLiveOutput, error) {
		return &dynamodb.DescribeTimeToLiveOutput{}, nil
	}}}
	f.describeNamed = func(name string) (*dynamodb.DescribeTableOutput, error) {
		mu.Lock()
		defer mu.Unlock()
		described = append(described, name)
		if name == missing {
			return nil, &types.ResourceNotFoundException{Message: aws.String("no such table")}
		}
		return describeTable([]string{"pk:HASH", "sk:RANGE"}, "pk:S", "sk:S"), nil
	}
	d := newDynamo(f, DynamoConfig{Table: "dedupe", Shards: 3})
	err := d.Check(t.Context())
	require.Error(t, err)
	assert.ElementsMatch(t, []string{"dedupe-0", "dedupe-1", "dedupe-2"}, described, "every table is read whatever another answers")
	assert.ErrorIs(t, d.Tenant("acme").Apply(true), ErrUnavailable)

	mu.Lock()
	missing = ""
	mu.Unlock()
	require.NoError(t, d.Check(t.Context()))
	assert.NoError(t, d.Tenant("acme").Apply(true))
}

// checkFake answers DescribeTable by table name.
type checkFake struct {
	fakeDynamo
	describeNamed func(string) (*dynamodb.DescribeTableOutput, error)
}

func (f *checkFake) DescribeTable(_ context.Context, in *dynamodb.DescribeTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	return f.describeNamed(*in.TableName)
}
