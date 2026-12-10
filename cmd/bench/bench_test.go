package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// summarize must use exact nearest-rank percentiles and only count operations
// that completed inside the measured window.
func TestSummarize(t *testing.T) {
	var s []sample
	for i := 1; i <= 100; i++ { // latencies 1..100 ms, completed at 1..100 s
		s = append(s, sample{end: time.Duration(i) * time.Second, lat: time.Duration(i) * time.Millisecond})
	}
	st := summarize(s, 0, 0, 101*time.Second)
	if st.ops != 100 || st.p50 != 50 || st.p99 != 99 || st.max != 100 {
		t.Fatalf("got %+v", st)
	}
	st = summarize(s, 0, 50*time.Second, 60*time.Second) // completions at 50..59 s
	if st.ops != 10 || st.max != 59 || st.thrpt != 1 {
		t.Fatalf("window: got %+v", st)
	}
}

// peakOf takes the median over repetitions per concurrency level, then the best level.
func TestPeakOf(t *testing.T) {
	csv := "mode,nodes,mix,fsync,value_bytes,clients,throughput_ops_s\n" +
		"closed,5,write,sync,128,4,100\nclosed,5,write,sync,128,4,300\nclosed,5,write,sync,128,4,200\n" + // median 200
		"closed,5,write,sync,128,64,900\nclosed,5,write,sync,128,64,10\nclosed,5,write,sync,128,64,500\n" + // median 500
		"closed,3,write,sync,128,64,9999\nopen,5,write,sync,128,64,9999\n" // other configs are ignored
	f := filepath.Join(t.TempDir(), "b.csv")
	if err := os.WriteFile(f, []byte(csv), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := peakOf(f, 5, "write", "sync", 128); got != 500 {
		t.Fatalf("peak %v, want 500", got)
	}
}
