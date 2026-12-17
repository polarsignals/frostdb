package arrowutils_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/polarsignals/frostdb/pqarrow/arrowutils"
)

// buildDictListRecord returns a record with one list<dictionary<uint32, binary>>
// column of rows lists of width values each, drawn from distinct values, and
// indices that reverse the row order.
func buildDictListRecord(tb testing.TB, mem memory.Allocator, rows, width, distinct int) (arrow.Record, *array.Int32) {
	tb.Helper()
	typ := arrow.ListOf(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint32, ValueType: arrow.BinaryTypes.Binary})
	b := array.NewListBuilder(mem, typ.Elem())
	defer b.Release()
	vb := b.ValueBuilder().(*array.BinaryDictionaryBuilder)
	for r := 0; r < rows; r++ {
		b.Append(true)
		for w := 0; w < width; w++ {
			require.NoError(tb, vb.AppendString(fmt.Sprintf("location-%d", (r*7+w)%distinct)))
		}
	}
	col := b.NewArray()
	defer col.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "stacktrace", Type: typ, Nullable: true}}, nil)
	rec := array.NewRecord(schema, []arrow.Array{col}, int64(rows))

	ib := array.NewInt32Builder(mem)
	defer ib.Release()
	for r := rows - 1; r >= 0; r-- {
		ib.Append(int32(r))
	}
	return rec, ib.NewInt32Array()
}

func BenchmarkTakeDictList(b *testing.B) {
	for _, rows := range []int{10_000, 50_000, 100_000} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			mem := memory.NewGoAllocator()
			rec, indices := buildDictListRecord(b, mem, rows, 32, 20_000)
			defer rec.Release()
			defer indices.Release()
			ctx := compute.WithAllocator(context.Background(), mem)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := arrowutils.Take(ctx, rec, indices)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}

func TestTakeDictListKeepsRowValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	rec, indices := buildDictListRecord(t, mem, 2_000, 5, 300)
	defer rec.Release()
	defer indices.Release()

	out, err := arrowutils.Take(compute.WithAllocator(context.Background(), mem), rec, indices)
	require.NoError(t, err)
	defer out.Release()

	in := rec.Column(0).(*array.List)
	got := out.Column(0).(*array.List)
	require.Equal(t, in.Len(), got.Len())
	rowValues := func(l *array.List, row int) []string {
		d := l.ListValues().(*array.Dictionary)
		dict := d.Dictionary().(*array.Binary)
		start, end := l.ValueOffsets(row)
		vals := make([]string, 0, end-start)
		for j := start; j < end; j++ {
			vals = append(vals, string(dict.Value(d.GetValueIndex(int(j)))))
		}
		return vals
	}
	for row := 0; row < got.Len(); row++ {
		require.Equal(t, rowValues(in, int(indices.Value(row))), rowValues(got, row), "row %d", row)
	}
}
