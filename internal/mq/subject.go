package mq

import (
	"fmt"
	"strings"

	"github.com/Wave-RF/WaveHouse/internal/keyenc"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// The embedded broker's naming. Private to this package: everything else
// addresses events by Topic.
const (
	// Each tenant's queue is four JetStream streams named after it:
	// INGEST_<tenant>, STAGE_<tenant> (the dedupe stage, ahead of the ingest
	// stream), HISTORY_<tenant> and DLQ_<tenant>. The prefixes differ
	// in their first letter, so no tenant id makes one kind's name another's,
	// and the tenant grammar (tenant.Parse: letters, digits, '_' and '-', at
	// most tenant.MaxLen bytes) keeps every name inside JetStream's. No
	// namespacing beyond that: the embedded server is private to the WaveHouse
	// process.
	ingestStreamPrefix  = "INGEST_"
	stageStreamPrefix   = "STAGE_"
	historyStreamPrefix = "HISTORY_"
	dlqStreamPrefix     = "DLQ_"

	// legacyIngestStream / legacyDLQStream are the one pair an earlier build
	// kept for every tenant. Their subjects (ingest.> and dlq.>) overlap every
	// tenant's, and JetStream refuses a stream whose subjects overlap
	// another's, so NewEmbedded deletes them.
	legacyIngestStream = "WAVEHOUSE"
	legacyDLQStream    = "WAVEHOUSE_DLQ"

	// A topic's subject is <prefix><tenant>.<table>[.<scope>]: the tenant id
	// verbatim — its grammar (tenant.Parse) admits only letters, digits, '_'
	// and '-', so it is one token as it is — then the table and scope each
	// as one encoded token. Tenant first so one wildcard selects a tenant's
	// traffic (ingest.acme.>), which is what the tenant's streams hold. The
	// same topic has the same tail on every kind, so parking a message on the
	// dead-letter queue, or recording it in the history, is a prefix swap.
	// The live subjects are held by no stream: the tenant's ingest stream
	// republishes every row it stores there (live.go).
	// The dedupe subjects are the tenant's stage stream's: the dedupe stage
	// (Stage), never republished.
	ingestPrefix = "ingest."
	dedupePrefix = "dedupe."
	livePrefix   = "live."
	histPrefix   = "hist."
	dlqPrefix    = "dlq."
)

// ingestStreamName / historyStreamName / dlqStreamName name tenant id's
// three streams.
func ingestStreamName(id tenant.ID) string  { return ingestStreamPrefix + string(id) }
func stageStreamName(id tenant.ID) string   { return stageStreamPrefix + string(id) }
func historyStreamName(id tenant.ID) string { return historyStreamPrefix + string(id) }
func dlqStreamName(id tenant.ID) string     { return dlqStreamPrefix + string(id) }

// tenantSubjects is every subject of tenant id's under prefix: what its
// stream of that kind holds.
func tenantSubjects(prefix string, id tenant.ID) string { return prefix + string(id) + ".>" }

// streamTenant recovers the tenant a stream name carries under prefix, false
// for any other name: a stream of the other kind, a legacy one, or a name no
// tenant id could have produced.
func streamTenant(prefix, name string) (tenant.ID, bool) {
	rest, ok := strings.CutPrefix(name, prefix)
	if !ok {
		return "", false
	}
	id, err := tenant.Parse(rest)
	return id, err == nil
}

// subject renders a caller's topic under prefix. The tenant is checked
// against its grammar here, on the way to the wire: an empty one — a caller
// that never set it — must not become a subject of some other tenant's, and
// one with a dot or a wildcard would split or widen the subject.
func subject(prefix string, t Topic) (string, error) {
	if _, err := tenant.Parse(string(t.Tenant)); err != nil {
		return "", fmt.Errorf("topic tenant: %w", err)
	}
	return prefix + t.key(), nil
}

// topicKey is the tail of a subject carrying prefix — the key() of the topic
// it was published on. A trim, no decoding.
func topicKey(prefix, subj string) string {
	return strings.TrimPrefix(subj, prefix)
}

// keyTenant is the tenant a topic key leads with — the token that decides
// which tenant's stream its subject lands in — whether or not the rest of
// the key parses.
func keyTenant(key string) (tenant.ID, bool) {
	first, _, _ := strings.Cut(key, ".")
	id, err := tenant.Parse(first)
	return id, err == nil
}

// parseTopicKey recovers the Topic from a subject tail: the tenant token,
// read verbatim as keyTenant reads it, then one or two escaped tokens, table
// and scope (keyenc.Split). A tail this package could not have written — one
// token, more than three, a token that does not decode, a tenant outside the
// grammar — cannot be split reliably, so the whole of it becomes the table of
// no tenant rather than being dropped.
func parseTopicKey(tail string) Topic {
	first, rest, ok := strings.Cut(tail, ".")
	if !ok {
		return Topic{Table: tail}
	}
	id, idErr := tenant.Parse(first)
	fields, fieldsErr := keyenc.Split(rest, '.')
	if idErr != nil || fieldsErr != nil {
		return Topic{Table: tail}
	}
	switch len(fields) {
	case 1:
		return Topic{Tenant: id, Table: fields[0]}
	case 2:
		return Topic{Tenant: id, Table: fields[0], Scope: fields[1]}
	}
	return Topic{Table: tail}
}
