package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type result struct {
	SteadyElapsedS        float64 `json:"steady_elapsed_s,omitempty"`
	Keyspaces             int     `json:"keyspaces"`
	Conns                 int     `json:"conns"`
	DurationS             float64 `json:"duration_s"`
	SetupMs               float64 `json:"setup_ms"`
	SetupErrors           int     `json:"setup_errors"`
	ReadOps               int     `json:"read_ops"`
	ReadErrors            int     `json:"read_errors"`
	ReadP50Ms             float64 `json:"read_p50_ms"`
	ReadP99Ms             float64 `json:"read_p99_ms"`
	CASOps                int     `json:"cas_ops"`
	CASErrors             int     `json:"cas_errors"`
	CASP50Ms              float64 `json:"cas_p50_ms"`
	CASP99Ms              float64 `json:"cas_p99_ms"`
	WatchEvents           int     `json:"watch_events"`
	WatchP50Ms            float64 `json:"watch_p50_ms"`
	WatchP99Ms            float64 `json:"watch_p99_ms"`
	RevokeStormMs         float64 `json:"revoke_storm_ms"`
	RevokeErrors          int     `json:"revoke_errors"`
	TimeoutErrors         int     `json:"timeout_errors"`
	TooManyRequestsErrors int     `json:"too_many_requests_errors"`
	OtherErrors           int     `json:"other_errors"`
	ServerCPUSec          float64 `json:"server_cpu_sec"`
	ServerCPUUsPerOp      float64 `json:"server_cpu_us_per_op"`
	ServerPeakRSSMB       float64 `json:"server_peak_rss_mb"`
	ServerPeakGoroutines  int     `json:"server_peak_goroutines"`
}

type metrics struct {
	sync.Mutex
	result
	reads, writes, watches []time.Duration
}

func (m *metrics) recordError(err error) {
	switch {
	case strings.Contains(err.Error(), "too many requests"):
		m.TooManyRequestsErrors++
	case errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded,
		strings.Contains(err.Error(), "timeout"), strings.Contains(err.Error(), "timed out"):
		m.TimeoutErrors++
	default:
		m.OtherErrors++
	}
}

func (m *metrics) record(samples *[]time.Duration, failures *int, start time.Time, err error) {
	elapsed := time.Since(start)
	m.Lock()
	defer m.Unlock()
	if err != nil {
		*failures++
		m.recordError(err)
		return
	}
	*samples = append(*samples, elapsed)
}

func percentiles(samples []time.Duration) (float64, float64) {
	n := len(samples)
	if n == 0 {
		return 0, 0
	}
	slices.Sort(samples)
	return samples[(n-1)/2].Seconds() * 1000, samples[(99*n-1)/100].Seconds() * 1000
}

func cpuTicks(stat string) (uint64, error) {
	// The comm field may contain spaces and closing parentheses. The suffix starts at field 3.
	end := strings.LastIndexByte(stat, ')')
	fields := strings.Fields(stat[end+1:])
	if end < 0 || len(fields) < 13 {
		return 0, fmt.Errorf("invalid process stat")
	}
	user, err := strconv.ParseUint(fields[11], 10, 64)
	if err != nil {
		return 0, err
	}
	system, err := strconv.ParseUint(fields[12], 10, 64)
	return user + system, err
}

func cpuSeconds(pids []int) (float64, error) {
	var total uint64
	for _, pid := range pids {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return 0, err
		}
		ticks, err := cpuTicks(string(data))
		if err != nil {
			return 0, err
		}
		total += ticks
	}
	// Linux /proc reports CPU time in USER_HZ (100 ticks/s on amd64).
	return float64(total) / 100, nil
}

func goroutines(addr string) (int, error) {
	resp, err := statsClient.Get("http://" + addr + "/stats")
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var s struct{ Goroutines int }
	err = json.NewDecoder(resp.Body).Decode(&s)
	return s.Goroutines, err
}

var statsClient = http.Client{Timeout: time.Second}

func (r *result) sample(pids []int, addresses []string) error {
	var rss, count int
	for _, pid := range pids {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
		if err != nil {
			return err
		}
		_, suffix, _ := strings.Cut(string(data), "VmRSS:")
		var kb int
		if _, err := fmt.Sscan(suffix, &kb); err != nil {
			return err
		}
		rss += kb
	}
	r.ServerPeakRSSMB = max(r.ServerPeakRSSMB, float64(rss)/1024)
	for _, addr := range addresses {
		n, err := goroutines(addr)
		if err != nil {
			return err
		}
		count += n
	}
	r.ServerPeakGoroutines = max(r.ServerPeakGoroutines, count)
	return nil
}
