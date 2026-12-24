// Package bench measures the log on the real disk. See bench/README.md.
//
//	go test -run '^$' -bench . -benchtime 3s -count 5 ./bench
package bench

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/jayyyyqwq/spindle"
)

var ctx = context.Background()

func openLog(b *testing.B, policy spindle.SyncPolicy) *spindle.Log {
	b.Helper()
	l, err := spindle.Open(spindle.Options{Dir: b.TempDir(), Sync: policy})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { l.Close() })
	return l
}

var value = make([]byte, 100)

// BenchmarkAppend appends one 100-byte record per call from a number of
// concurrent writers. With SyncAlways and one writer every record pays for its
// own fsync. More writers let the log group their appends under one fsync.
func BenchmarkAppend(b *testing.B) {
	cases := []struct {
		policy  spindle.SyncPolicy
		name    string
		writers int
	}{
		{spindle.SyncAlways, "always", 1},
		{spindle.SyncAlways, "always", 8},
		{spindle.SyncAlways, "always", 64},
		{spindle.SyncNever, "never", 1},
		{spindle.SyncNever, "never", 64},
	}
	for _, tc := range cases {
		b.Run(fmt.Sprintf("sync=%s/writers=%d", tc.name, tc.writers), func(b *testing.B) {
			l := openLog(b, tc.policy)
			b.SetBytes(int64(len(value)))
			b.ResetTimer()

			var wg sync.WaitGroup
			per := b.N / tc.writers
			extra := b.N % tc.writers
			for w := 0; w < tc.writers; w++ {
				n := per
				if w < extra {
					n++
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < n; i++ {
						if _, err := l.Append(ctx, spindle.Record{Value: value}); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.StopTimer()

			st := l.Stats()
			if st.Appends > 0 {
				b.ReportMetric(float64(st.Syncs)/float64(st.Appends), "fsyncs/append")
				b.ReportMetric(float64(st.Appends)/float64(max(st.Batches, 1)), "appends/write")
			}
		})
	}
}

// BenchmarkAppendBatch is the other way to amortise fsyncs: the caller sends 100
// records in one Append. One writer, SyncAlways. ns/op is per record.
func BenchmarkAppendBatch(b *testing.B) {
	const batch = 100
	l := openLog(b, spindle.SyncAlways)
	recs := make([]spindle.Record, batch)
	for i := range recs {
		recs[i] = spindle.Record{Value: value}
	}
	b.SetBytes(int64(len(value)))
	b.ResetTimer()
	for i := 0; i < b.N; i += batch {
		n := min(batch, b.N-i)
		if _, err := l.Append(ctx, recs[:n]...); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	st := l.Stats()
	b.ReportMetric(float64(st.Syncs)/float64(max(st.Records, 1)), "fsyncs/record")
}

// BenchmarkReadSequential reads a preloaded log from the start in pages of 1000
// records. ns/op is per record.
func BenchmarkReadSequential(b *testing.B) {
	l := openLog(b, spindle.SyncNever)
	recs := make([]spindle.Record, 1000)
	for i := range recs {
		recs[i] = spindle.Record{Value: value}
	}
	const total = 200_000
	for i := 0; i < total; i += len(recs) {
		if _, err := l.Append(ctx, recs...); err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(int64(len(value)))
	b.ResetTimer()

	next := uint64(0)
	for i := 0; i < b.N; {
		if next >= l.End() {
			next = 0
		}
		got, err := l.Read(next, min(1000, b.N-i), 8<<20)
		if err != nil {
			b.Fatal(err)
		}
		next += uint64(len(got))
		i += len(got)
	}
}
