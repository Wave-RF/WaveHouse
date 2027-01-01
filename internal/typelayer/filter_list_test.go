package typelayer

import (
	"github.com/Wave-RF/WaveHouse/internal/discovery"
)

// listTable has one column per type, x among the names: the parameter of the
// lambda render writes over an integer list.
func listTable() (*discovery.TableSchema, []string, [][]byte) {
	cols := []discovery.Column{
		{Name: "x", Type: "UInt8"},
		{Name: "i64", Type: "Int64"},
		{Name: "u256", Type: "Nullable(UInt256)"},
		{Name: "lc", Type: "LowCardinality(UInt64)"},
		{Name: "s", Type: "String"},
		{Name: "ls", Type: "LowCardinality(Nullable(String))"},
		{Name: "fs", Type: "FixedString(3)"},
		{Name: "id", Type: "UUID"},
		{Name: "e", Type: "Enum8('a' = 1, 'b' = 2, '1' = 5)"},
		{Name: "d", Type: "Decimal(9, 2)"},
		{Name: "f", Type: "Float32"},
		{Name: "b", Type: "Bool"},
		{Name: "day", Type: "Date"},
		{Name: "ts", Type: "DateTime('Asia/Tokyo')"},
		{Name: "ms", Type: "Nullable(DateTime64(3))"},
		{Name: "ip", Type: "IPv6"},
		{Name: "arr", Type: "Array(UInt8)"},
	}
	names := make([]string, len(cols))
	for i := range cols {
		cols[i].Position = uint64(i + 1)
		names[i] = cols[i].Name
	}
	return &discovery.TableSchema{Name: "lists", Columns: cols}, names, [][]byte{
		[]byte(`[1,1,1,1,"1","1","1","61f0c404-5cb3-11e7-907b-a6006ad3dba0","1",1,1,true,"2026-06-21","2026-06-21 04:00:00","2026-06-21 04:00:00","::1",[1]]`),
		[]byte(`[255,-1,null,18446744073709551615,"a\\'b\t\n",null,"abc","00000000-0000-0000-0000-000000000000","a",1.5,0.1,false,"1970-01-01","2026-06-21 13:00:00",null,"::ffff:127.0.0.1",[]]`),
	}
}
