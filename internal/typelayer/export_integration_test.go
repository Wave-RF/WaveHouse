//go:build integration

package typelayer

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// expressionContainers are types of c that hold a value for each @.
var expressionContainers = []struct{ name, typ, value string }{
	{"plain", "@", "@"},
	{"array", "Array(@)", "[@]"},
	{"map", "Map(String, @)", `{"k":@}`},
	{"tuple", "Tuple(x @, y String)", `{"x":@,"y":"s"}`},
	{"variant", "Variant(Array(@), Int64)", "[@]"},
	{"path", "JSON(x @)", `{"x":@}`},
	{"json", "JSON", `{"x":@,"y":[@]}`},
}

// TestIngest_ExpressionsAsTheServerComputes: a DEFAULT, a CHECK and a role's check over a
// DEFAULT see each value as they do in an INSERT of the body into the server.
func TestIngest_ExpressionsAsTheServerComputes(t *testing.T) {
	ch := startZonedClickHouse(t, "UTC")
	version := strings.TrimSpace(ch.do("SELECT version()", nil, nil))
	eng := testEngine(t)
	user := "default"
	insert := func(t *testing.T, table, format, body string) bool { // as the worker sends it
		q := url.Values{}
		for name, value := range InsertSettings() {
			q.Set(name, value)
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ch.url+"/?"+q.Encode(), strings.NewReader("INSERT INTO "+table+" FORMAT "+format+"\n"+body))
		require.NoError(t, err)
		req.SetBasicAuth(user, "test")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		_, err = io.Copy(io.Discard, resp.Body)
		require.NoError(t, err)
		return resp.StatusCode == http.StatusOK
	}
	judge := func(t *testing.T, table, record string, checks ...Predicate) Batch {
		schema := ch.schema(table)
		schema.DDL = strings.TrimSpace(ch.do("SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = '"+table+"' FORMAT TSVRaw", nil, nil))
		eng.Bind(tenant.ID(table), version, "UTC", []*discovery.TableSchema{schema})
		b, err := eng.IngestRole(t.Context(), tenant.ID(table), table, RoleShape{}, FormatJSONEachRow, IngestOptions{}, []byte(record+"\n"), checks...)
		require.NoError(t, err)
		return b
	}
	literal := strings.NewReplacer(`\`, `\\`, `'`, `\'`)
	functions := []string{"toString(c)", "toJSONString(c)"}
	for _, v := range []struct{ name, typ, value string }{
		{"time", "DateTime", `"2021-01-01 00:00:00"`},
		{"infinity", "Float64", `"inf"`},
		{"slash", "String", `"a/b"`},
	} {
		for _, in := range expressionContainers {
			name, typ := v.name+"_"+in.name, strings.ReplaceAll(in.typ, "@", v.typ)
			record := `{"c":` + strings.ReplaceAll(in.value, "@", v.value) + `}`
			ch.do("CREATE TABLE d_"+name+" (c "+typ+", s String DEFAULT "+functions[0]+", j String DEFAULT "+functions[1]+") ENGINE = MergeTree ORDER BY tuple()", nil, nil)
			require.True(t, insert(t, "d_"+name, "JSONEachRow", record), record)
			var want []string
			require.NoError(t, json.Unmarshal([]byte(ch.do("SELECT s, j FROM d_"+name+" FORMAT JSONCompactEachRow", nil, nil)), &want))

			b := judge(t, "d_"+name, record)
			require.Len(t, b.Rows, 1)
			var line []json.RawMessage
			require.NoError(t, json.Unmarshal(b.Rows[0].Line, &line), b.Rows[0].Message)
			for i, f := range functions {
				var got string
				require.NoError(t, json.Unmarshal(line[i+1], &got))
				assert.Equal(t, want[i], got, "DEFAULT %s, %s of %s", f, typ, record)
				column := []string{"s", "j"}[i]
				checked := judge(t, "d_"+name, record, Predicate{Column: column, Op: "=", Values: want[i : i+1]})
				require.Len(t, checked.Rows, 1)
				assert.NotNil(t, checked.Rows[0].Line, "a check for the stored value of %s: %s %s", f, checked.Rows[0].CheckReason, checked.Rows[0].Message)
				text := "'" + literal.Replace(want[i]) + "'"
				for n, check := range []string{f + " = " + text, f + " != " + text, "[1, " + f + " != " + text + "] = [1, 1]"} {
					table, stores := fmt.Sprintf("c_%s_%d_%d", name, i, n), n == 0
					ch.do("CREATE TABLE "+table+" (c "+typ+", CONSTRAINT k CHECK "+check+") ENGINE = MergeTree ORDER BY tuple()", nil, nil)
					require.Equal(t, stores, insert(t, table, "JSONEachRow", record), record)
					b := judge(t, table, record)
					accepted := b.Refused == nil && b.Declined == "" && len(b.Rows) == 1 && b.Rows[0].Line != nil
					assert.Equal(t, stores, accepted, "CHECK %s, %s of %s", check, typ, record)
				}
			}
		}
	}

	for name, refuses := range map[string]string{"stored": "> 0", "refused": "= 0"} {
		for clause, definition := range textClauses(refuses) {
			table := name + "_" + strings.ReplaceAll(clause, " ", "_")
			ch.do("CREATE TABLE "+table+" "+definition, nil, nil)
			stores := insert(t, table, "JSONEachRow", textClausesRecord)
			assert.Equal(t, name == "stored", stores, table)
			b := judge(t, table, strings.TrimSpace(textClausesRecord))
			require.Empty(t, b.Declined, table)
			assert.Equal(t, stores, b.Refused == nil && b.Rows[0].Line != nil, table)
		}
	}

	// The same INSERT by a user whose profile writes each value in the other way.
	ch.do("CREATE USER other IDENTIFIED BY 'test' SETTINGS date_time_output_format = 'iso', output_format_json_escape_forward_slashes = 0, output_format_json_quote_denormals = 1", nil, nil)
	ch.do("GRANT INSERT, SELECT ON *.* TO other", nil, nil)
	ch.do("CREATE TABLE profiles (t DateTime, f Float64, s String, m String MATERIALIZED toJSONString((t, f, s)), CONSTRAINT k CHECK toJSONString([t]) = '[\"2021-01-01 00:00:00\"]') ENGINE = MergeTree ORDER BY tuple()", nil, nil)
	for _, user = range []string{"default", "other"} {
		assert.True(t, insert(t, "profiles", "JSONEachRow", `{"t":"2021-01-01 00:00:00","f":"inf","s":"a/b"}`), user)
	}
	user = "default"
	assert.Equal(t, strings.Repeat(`["2021-01-01 00:00:00",null,"a\/b"]`+"\n", 2), ch.do("SELECT m FROM profiles FORMAT TSVRaw", nil, nil))

	for _, table := range []string{"own", "got"} {
		ch.do("CREATE TABLE p_"+table+" (c JSON(p String)) ENGINE = MergeTree ORDER BY tuple()", nil, nil)
	}
	const record = `{"c":{"p":["a/b"]}}`
	require.True(t, insert(t, "p_own", "JSONEachRow", record))
	b := judge(t, "p_got", record)
	require.Len(t, b.Rows, 1)
	require.True(t, insert(t, "p_got", "JSONCompactEachRow", string(storedLine(t, b.Columns, b.Rows[0]))))
	read := func(table string) string {
		return ch.do("SELECT hex(c.p) FROM p_"+table+" FORMAT TSVRaw", nil, nil)
	}
	assert.Equal(t, read("own"), read("got"), "an array at a path declared as String")
}
