package ingest

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEventMessage_RoundTrip(t *testing.T) {
	t.Parallel()
	evt := EventMessage{
		TableName:         "clicks",
		Scope:             "org:1",
		ReceivedTimestamp: "2024-01-01T00:00:00Z",
		Format:            FormatJSONCompactEachRow,
		Columns:           []string{"page", "count"},
		Row:               json.RawMessage(`["/home",9007199254740993]`),
	}
	data, err := json.Marshal(evt)
	require.NoError(t, err)

	var got EventMessage
	require.NoError(t, json.Unmarshal(data, &got))
	assert.Equal(t, evt.TableName, got.TableName)
	assert.Equal(t, evt.Scope, got.Scope)
	assert.Equal(t, evt.ReceivedTimestamp, got.ReceivedTimestamp)
	assert.Equal(t, FormatJSONCompactEachRow, got.Format)
	assert.Equal(t, evt.Columns, got.Columns)
	assert.JSONEq(t, string(evt.Row), string(got.Row))
	assert.Contains(t, string(got.Row), "9007199254740993",
		"the row survives the round trip as raw JSON, so a 64-bit id keeps its digits")
}

// TestSmaller: an event has each cell's text once at the least, the client's where it
// carries both, so that the INSERT gets the same row. One with no source, or data that
// is no event, has no other form.
func TestSmaller(t *testing.T) {
	t.Parallel()
	const head = `{"table_name":"events","scope":"s","received_timestamp":"t","format":"JSONCompactEachRow","columns":["id","v"],"row":[9007199254740993,`
	smaller, ok := Smaller([]byte(head + `{"a":{"b":20}}],"source":{"v":{"a.b":20.0,"\u003c":"\u003c"}}}`))
	require.True(t, ok)
	assert.Equal(t, head+`{"a.b":20.0,"\u003c":"\u003c"}]}`, string(smaller))
	for _, data := range []string{head + "20]}", head + `20],"source":{}}`, head + `20,1],"source":{"v":20.0}}`, head, ""} {
		_, ok = Smaller([]byte(data))
		assert.False(t, ok, data)
	}
}

// TestEventMessage_EncodeLarge: an event that would be large with both texts of a cell
// goes with one.
func TestEventMessage_EncodeLarge(t *testing.T) {
	t.Parallel()
	event := func(pad int) string {
		m := EventMessage{Columns: []string{"p", "v"}, Row: json.RawMessage(`["` + strings.Repeat("x", pad) + `",20]`), Source: map[string]json.RawMessage{"v": json.RawMessage("20.0")}}
		data, err := m.Encode()
		require.NoError(t, err)
		return string(data)
	}
	pad := maxTwice - len(event(0))
	assert.Len(t, event(pad), maxTwice)
	assert.Contains(t, event(pad), `",20],"source":{"v":20.0}}`)
	assert.Contains(t, event(pad+1), `",20.0]}`)
}

// TestEventMessage_StoredRow: the INSERT's line is Row with the source's cells
// in place, each one JSON value whatever its text holds, and Row itself where
// there is no source.
func TestEventMessage_StoredRow(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, envelope, want string
	}{
		{"no source", `{"columns":["id","v"],"row":[1,20]}`, `[1,20]`},
		{"one cell", `{"columns":["id","v"],"row":[1,20],"source":{"v":20.0}}`, `[1,20.0]`},
		{"every cell", `{"columns":["a","b"],"row":[1,{"x":2}],"source":{"b":{"x":2.0},"a":1.0}}`, `[1.0,{"x":2.0}]`},
		{"a name that is no column", `{"columns":["id"],"row":[1],"source":{"v":20.0}}`, `[1]`},
		{"brackets, quotes and escapes", `{"columns":["id","v"],"row":[1,{"a":""}],"source":{"v":{"a":"],[2,\"\\\u000a","b":1.0}}}`, `[1,{"a":"],[2,\"\\\u000a","b":1.0}]`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var m EventMessage
			require.NoError(t, json.Unmarshal([]byte(tt.envelope), &m))
			var cells []json.RawMessage
			require.NoError(t, json.Unmarshal(m.Row, &cells))
			got := m.StoredRow(cells)
			assert.Equal(t, tt.want, string(got))
			assert.NotContains(t, string(got), "\n", "one line")
		})
	}
}

// TestEventMessage_KeepsTheRowsText: every string of an event goes out, and into
// the INSERT, in the bytes ClickHouse wrote.
func TestEventMessage_KeepsTheRowsText(t *testing.T) {
	t.Parallel()
	const row, sent = "[{\"<b>&\":100,\"\u2028\":\"a>b\"},20]", "{\"<b>&\":100.0,\"\u2028\":\"a>b\"}"
	m := EventMessage{TableName: "t", Format: FormatJSONCompactEachRow, Columns: []string{"a", "b"}, Row: json.RawMessage(row), Source: map[string]json.RawMessage{"a": json.RawMessage(sent)}}

	data, err := m.Encode()
	require.NoError(t, err)
	assert.Contains(t, string(data), `"row":`+row)
	assert.Contains(t, string(data), `"source":{"a":`+sent+`}`)
	var read EventMessage
	require.NoError(t, json.Unmarshal(data, &read))
	assert.Equal(t, m, read)

	smaller, ok := Smaller(data)
	require.True(t, ok)
	assert.Contains(t, string(smaller), `"row":[`+sent+`,20]}`)

	var cells []json.RawMessage
	require.NoError(t, json.Unmarshal(read.Row, &cells))
	assert.Equal(t, "["+sent+",20]", string(read.StoredRow(cells)))
}
