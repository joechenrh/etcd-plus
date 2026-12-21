package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCPUTicks(t *testing.T) {
	stat := "55 (my process) name) S 1 2 3 4 5 6 7 8 9 10 120 34 99"
	if got, err := cpuTicks(stat); err != nil || got != 154 {
		t.Fatalf("got %d, %v, want 154 ticks", got, err)
	}
	for _, bad := range []string{"", "55 (short) R", "55 (bad) R 1 2 3 4 5 6 7 8 9 10 x 34", "55 (bad) R 1 2 3 4 5 6 7 8 9 10 120 x"} {
		if _, err := cpuTicks(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestPercentiles(t *testing.T) {
	if p50, p99 := percentiles(nil); p50 != 0 || p99 != 0 {
		t.Errorf("empty sample gave %v, %v", p50, p99)
	}
	samples := make([]time.Duration, 100)
	for i := range samples {
		samples[i] = time.Duration(100-i) * time.Millisecond
	}
	if p50, p99 := percentiles(samples); p50 != 50 || p99 != 99 {
		t.Errorf("got %v, %v, want 50, 99", p50, p99)
	}
	if p50, p99 := percentiles([]time.Duration{500 * time.Microsecond}); p50 != 0.5 || p99 != 0.5 {
		t.Errorf("single sample gave %v, %v", p50, p99)
	}
}

func TestErrorCounts(t *testing.T) {
	var m metrics
	for _, err := range []error{
		context.DeadlineExceeded,
		status.Error(codes.DeadlineExceeded, "expired"),
		errors.New("etcdserver: request timed out"),
		errors.New("etcdserver: too many requests"),
		errors.New("revision mismatch"),
	} {
		m.record(&m.writes, &m.CASErrors, time.Now(), err)
	}
	if m.CASErrors != 5 || m.TimeoutErrors != 3 || m.TooManyRequestsErrors != 1 || m.OtherErrors != 1 || len(m.writes) != 0 {
		t.Fatalf("unexpected error counts %+v", m.result)
	}
}

func TestWriteOffset(t *testing.T) {
	const end = 60 * time.Second
	if got := writeOffset(89999, 1500); got >= end {
		t.Fatalf("last scheduled write at %v, want before %v", got, end)
	}
	if got := writeOffset(90000, 1500); got != end {
		t.Fatalf("next write at %v, want %v", got, end)
	}
}
