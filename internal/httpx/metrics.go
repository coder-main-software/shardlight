package httpx

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"
)

var latencyBuckets = []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5}

type histogram struct {
	buckets []uint64
	count   uint64
	sum     float64
}

// Metrics collects request counts and latencies in the Prometheus text format.
type Metrics struct {
	mu       sync.Mutex
	requests map[string]uint64
	latency  map[string]*histogram
}

func NewMetrics() *Metrics {
	return &Metrics{requests: map[string]uint64{}, latency: map[string]*histogram{}}
}

func (m *Metrics) Observe(route string, status int, took time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[fmt.Sprintf("route=%q,status=\"%d\"", route, status)]++
	h := m.latency[route]
	if h == nil {
		h = &histogram{buckets: make([]uint64, len(latencyBuckets))}
		m.latency[route] = h
	}
	sec := took.Seconds()
	for i, le := range latencyBuckets {
		if sec <= le {
			h.buckets[i]++
		}
	}
	h.count++
	h.sum += sec
}

func (m *Metrics) Write(w io.Writer) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var lines []string
	for labels, n := range m.requests {
		lines = append(lines, fmt.Sprintf("shardlight_requests_total{%s} %d", labels, n))
	}
	slices.Sort(lines)
	fmt.Fprintf(w, "# TYPE shardlight_requests_total counter\n%s\n", strings.Join(lines, "\n"))
	fmt.Fprintln(w, "# TYPE shardlight_request_seconds histogram")
	routes := make([]string, 0, len(m.latency))
	for r := range m.latency {
		routes = append(routes, r)
	}
	slices.Sort(routes)
	for _, r := range routes {
		h := m.latency[r]
		for i, le := range latencyBuckets {
			fmt.Fprintf(w, "shardlight_request_seconds_bucket{route=%q,le=\"%g\"} %d\n", r, le, h.buckets[i])
		}
		fmt.Fprintf(w, "shardlight_request_seconds_bucket{route=%q,le=\"+Inf\"} %d\n", r, h.count)
		fmt.Fprintf(w, "shardlight_request_seconds_sum{route=%q} %g\n", r, h.sum)
		fmt.Fprintf(w, "shardlight_request_seconds_count{route=%q} %d\n", r, h.count)
	}
}
