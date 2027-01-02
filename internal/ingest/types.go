package ingest

import (
	"encoding/json"
	"slices"

	"github.com/Wave-RF/WaveHouse/internal/typelayer"
)

// BufferConsumerName is the durable consumer name used by the ingest
// worker.
const BufferConsumerName = "buffer-consumer"

// FormatJSONCompactEachRow is the only row format the envelope carries today.
// It is stated on the wire rather than assumed so a reader can tell an envelope
// it understands from one it doesn't, and so a second format can be added
// without a third guess at what the bytes mean.
const FormatJSONCompactEachRow = "JSONCompactEachRow"

// EventMessage is the wire format published to the MQ.
//
// Row data travels POSITIONALLY: Row is one JSONCompactEachRow line (a JSON
// array, no trailing newline) as ClickHouse's own writer produced it, which
// Encode only compacts (but see once), and Columns names its positions: the table's wire
// columns in declaration order, whatever the role (a reader also takes any
// duplicate-free subset of them, which the INSERT can name too). The two are
// only meaningful together — a reader that cannot pair them (a length
// mismatch, an undecodable row, a repeated column name) has no way to map a
// value to a column and must fail closed rather than guess.
type EventMessage struct {
	TableName         string          `json:"table_name"`
	Scope             string          `json:"scope"`
	ReceivedTimestamp string          `json:"received_timestamp"`
	Format            string          `json:"format"`
	Columns           []string        `json:"columns"`
	Row               json.RawMessage `json:"row"`
	// Source is the record's own text of the cells the INSERT would store as
	// another value from Row, by column name: ClickHouse writes the float 20.0
	// as 20, which a JSON or Dynamic column reads back as an integer. The type
	// layer has checked that it reads as Row's value. What a client is shown is
	// Row, and a process that does not know the field inserts Row. A large event
	// has none, and this text in Row (once).
	Source map[string]json.RawMessage `json:"source,omitempty"`
}

// maxTwice bounds an event that carries the text of a cell twice, in Row and in Source:
// three quarters of what a NATS server takes by default, so that the history and the
// dead-letter queue, which add headers of their own, take what the queue took.
const maxTwice = 767 << 10

// Encode is m as it travels, the text of its row untouched, or m.once when it is large.
func (m *EventMessage) Encode() ([]byte, error) {
	data, err := typelayer.EncodeCells(m)
	if err == nil && len(data) > maxTwice {
		if once, ok := m.once(); ok {
			return typelayer.EncodeCells(once)
		}
	}
	return data, err
}

// once is m with the cells of its Source in Row, in place of the ones there, which
// leaves what the INSERT stores and what a stream's filters read as it was: clients see
// those cells in the text the record had. It is false for an event with no Source.
func (m *EventMessage) once() (*EventMessage, bool) {
	var cells []json.RawMessage
	if len(m.Source) == 0 || json.Unmarshal(m.Row, &cells) != nil || len(cells) != len(m.Columns) {
		return nil, false
	}
	once := *m
	once.Row, once.Source = m.StoredRow(cells), nil
	return &once, true
}

// Smaller is the event data holds in the least room it takes, for a queue that refused
// data as too large, and false when that is data itself.
func Smaller(data []byte) ([]byte, bool) {
	var m EventMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, false
	}
	once, ok := m.once()
	if !ok {
		return nil, false
	}
	smaller, err := typelayer.EncodeCells(once)
	return smaller, err == nil
}

// StoredRow is the row as the INSERT names it, one JSONCompactEachRow line:
// Row, with the cells that Source holds in place of its own. cells are Row's
// values, one per column.
func (m *EventMessage) StoredRow(cells []json.RawMessage) json.RawMessage {
	if len(m.Source) == 0 {
		return m.Row
	}
	stored := slices.Clone(cells)
	for i, name := range m.Columns {
		if sent, ok := m.Source[name]; ok {
			stored[i] = sent
		}
	}
	row, err := typelayer.EncodeCells(stored)
	if err != nil {
		return m.Row // not reached: decoded raw values encode
	}
	return row
}
