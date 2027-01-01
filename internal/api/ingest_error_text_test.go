package api

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
)

// TestIngest_ErrorsNameNoDeclaredText: a body no declared type can read, or an
// engine's own check refuses, is answered and logged with the column and the code,
// not with the type's own text. Not parallel: it captures the default logger.
func TestIngest_ErrorsNameNoDeclaredText(t *testing.T) {
	column := func(name, typ, expr string) discovery.Column {
		c := discovery.Column{Name: name, Type: typ}
		if expr != "" {
			c.HasDefault, c.DefaultKind, c.DefaultExpression = true, "DEFAULT", expr
		}
		return c
	}
	table := func(name, engine string, cols ...discovery.Column) *discovery.TableSchema {
		cols = append([]discovery.Column{{Name: "id", Type: "UInt64"}}, cols...)
		decls := make([]string, len(cols))
		for i := range cols {
			cols[i].Position = uint64(i + 1)
			decls[i] = strings.TrimSpace("`" + cols[i].Name + "` " + cols[i].Type + " " + cols[i].DefaultKind + " " + cols[i].DefaultExpression)
		}
		return &discovery.TableSchema{Name: name, Columns: cols, DDL: "CREATE TABLE db." + name + " (" + strings.Join(decls, ", ") + ") ENGINE = " + engine + " ORDER BY id"}
	}
	var tables []*discovery.TableSchema
	bodies := map[string][]string{}
	for i, typ := range []string{
		"Enum8('qzconst' = 1, 'qzconsttwo' = 2)", "Tuple(qzconst UInt8, qzconsttwo String)", "Tuple(a Enum8('qzconst' = 1))",
		"JSON(qzconst UInt8)", "JSON(b.qzconst UInt8)", "JSON(b Enum8('qzconst' = 1))", "JSON(b Tuple(qzconst UInt8))", "JSON(b JSON(qzconst UInt8))",
		"JSON(SKIP qzconst)", "JSON(SKIP b.qzconst)", "JSON(SKIP REGEXP 'qzconst.*')", "JSON(b UInt8, SKIP qzconst, SKIP REGEXP 'qzconst')",
	} {
		for j, wrapped := range []string{typ, "Array(" + typ + ")", "Map(String, " + typ + ")", "Variant(IPv6, " + typ + ")"} {
			tb := table(fmt.Sprintf("type_%d_%d", i, j), "MergeTree", column("v", wrapped, ""))
			tables = append(tables, tb)
			for _, v := range []string{
				`"zz"`, `"qzcons"`, `300`, `true`, `[1]`, `["zz"]`, `[{"b":"zz"}]`, `{}`, `{"b":"zz"}`, `{"b":"qzcons"}`, `{"b":300}`, `{"b":[1]}`, `{"b":{"c":"zz"}}`,
				`{"b":1,"b":2}`, `{"b":1e400}`, `{"b"}`, `{"b":`, `{"k":{"b":"zz"}}`, `{"k":"zz"}`, `{"k":{"b"}}`, `"{\"b\":\"zz\"}"`,
			} {
				bodies[tb.Name] = append(bodies[tb.Name], `{"id":1,"v":`+v+`}`)
			}
		}
	}
	// 113 is a value that only the definition has.
	versioned, replacing := "VersionedCollapsingMergeTree(sign, ver)", "ReplacingMergeTree(ver, is_deleted)"
	for i, tb := range []*discovery.TableSchema{
		table("", "CollapsingMergeTree(sign)", column("sign", "Int8", "113")),
		table("", "CollapsingMergeTree(sign)", column("sign", "Int8", "toInt8(length('qzconst') * 16 + 1)")),
		table("", versioned, column("sign", "Int8", "toInt8(concat('qzconst', toString(id)))"), column("ver", "UInt64", "")),
		table("", versioned, column("sign", "Int8", "1"), column("ver", "UInt64", "toUInt64(concat('qzconst', toString(id)))")),
		table("", replacing, column("ver", "UInt64", "113"), column("is_deleted", "UInt8", "113")),
		table("", replacing, column("ver", "UInt64", "toUInt64(concat('qzconst', toString(id)))"), column("is_deleted", "UInt8", "0")),
	} {
		tb.DDL = strings.Replace(tb.DDL, "db. ", fmt.Sprintf("db.engine_%d ", i), 1)
		tb.Name = fmt.Sprintf("engine_%d", i)
		tables = append(tables, tb)
		bodies[tb.Name] = []string{`{"id":1}`, `[{"id":1},{"id":2}]`}
	}

	logs := logtest.Capture(t, slog.LevelDebug)
	h := newTestIngestHandler(t, testutil.NewTestSchemaRegistry(t, tables), &testutil.MockPublisher{})
	refused := 0
	for _, tb := range tables {
		for _, body := range bodies[tb.Name] {
			w := httptest.NewRecorder()
			h.Handle(w, withTenant(rawIngestRequest(t, tb.Name, "application/json", body)))
			for _, declared := range []string{"qzconst", "113"} {
				assert.NotContains(t, w.Body.String(), declared, "%s: %s", tb.DDL, body)
			}
			if w.Code != http.StatusOK {
				refused++
			} else if strings.HasPrefix(tb.Name, "engine") {
				t.Errorf("%s accepts %s", tb.DDL, body)
			}
		}
	}
	for line := range strings.Lines(logs.String()) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		delete(record, "time")
		assert.NotContains(t, fmt.Sprint(record), "qzconst")
		assert.NotContains(t, fmt.Sprint(record), "113")
	}
	assert.Greater(t, refused, 700, "most of the bodies are bad for these types")
}
