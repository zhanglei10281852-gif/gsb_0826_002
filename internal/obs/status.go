package obs

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"sync/atomic"
	"time"

	"athena/internal/circuit"
)

type Stats struct {
	StartTime       time.Time
	Uptime          int64
	RequestsTotal   int64
	RequestsActive  int64
	Responses2xx    int64
	Responses4xx    int64
	Responses5xx    int64
	RetriesTotal    int64
	CircuitRejects  int64
}

type StatusServer struct {
	registry *circuit.Registry
	stats    *Stats
	logger   *Logger
}

func NewStatusServer(reg *circuit.Registry, stats *Stats, logger *Logger) *StatusServer {
	return &StatusServer{registry: reg, stats: stats, logger: logger}
}

type statusResponse struct {
	Service   string                     `json:"service"`
	Version   string                     `json:"version"`
	Uptime    string                     `json:"uptime"`
	StartTime time.Time                  `json:"start_time"`
	Stats     statsView                  `json:"stats"`
	Breakers  []circuit.Snapshot         `json:"breakers"`
}

type statsView struct {
	RequestsTotal  int64 `json:"requests_total"`
	RequestsActive int64 `json:"requests_active"`
	Responses2xx   int64 `json:"responses_2xx"`
	Responses4xx   int64 `json:"responses_4xx"`
	Responses5xx   int64 `json:"responses_5xx"`
	RetriesTotal   int64 `json:"retries_total"`
	CircuitRejects int64 `json:"circuit_rejects"`
}

func (s *StatusServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/status":
		s.handleStatus(w, r)
	case "/metrics":
		s.handleMetrics(w, r)
	case "/healthz":
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	default:
		http.NotFound(w, r)
	}
}

func (s *StatusServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	snaps := s.registry.SortedSnapshots()
	resp := statusResponse{
		Service:   "athena",
		Version:   "1.0.0",
		Uptime:    time.Since(s.stats.StartTime).Truncate(time.Millisecond).String(),
		StartTime: s.stats.StartTime,
		Stats: statsView{
			RequestsTotal:  atomic.LoadInt64(&s.stats.RequestsTotal),
			RequestsActive: atomic.LoadInt64(&s.stats.RequestsActive),
			Responses2xx:   atomic.LoadInt64(&s.stats.Responses2xx),
			Responses4xx:   atomic.LoadInt64(&s.stats.Responses4xx),
			Responses5xx:   atomic.LoadInt64(&s.stats.Responses5xx),
			RetriesTotal:   atomic.LoadInt64(&s.stats.RetriesTotal),
			CircuitRejects: atomic.LoadInt64(&s.stats.CircuitRejects),
		},
		Breakers: snaps,
	}
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(resp)
}

func (s *StatusServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	snaps := s.registry.SortedSnapshots()

	fmt.Fprintf(w, "# HELP athena_uptime_seconds Uptime in seconds.\n")
	fmt.Fprintf(w, "# TYPE athena_uptime_seconds counter\n")
	fmt.Fprintf(w, "athena_uptime_seconds %.3f\n\n", time.Since(s.stats.StartTime).Seconds())

	fmt.Fprintf(w, "# HELP athena_requests_total Total proxy requests.\n")
	fmt.Fprintf(w, "# TYPE athena_requests_total counter\n")
	fmt.Fprintf(w, "athena_requests_total %d\n\n", atomic.LoadInt64(&s.stats.RequestsTotal))

	fmt.Fprintf(w, "# HELP athena_requests_active Active in-flight requests.\n")
	fmt.Fprintf(w, "# TYPE athena_requests_active gauge\n")
	fmt.Fprintf(w, "athena_requests_active %d\n\n", atomic.LoadInt64(&s.stats.RequestsActive))

	for _, code := range []struct {
		name string
		v    int64
	}{
		{"2xx", atomic.LoadInt64(&s.stats.Responses2xx)},
		{"4xx", atomic.LoadInt64(&s.stats.Responses4xx)},
		{"5xx", atomic.LoadInt64(&s.stats.Responses5xx)},
	} {
		fmt.Fprintf(w, "athena_responses_total{code_class=%q} %d\n", code.name, code.v)
	}
	fmt.Fprintln(w)
	fmt.Fprintf(w, "athena_retries_total %d\n", atomic.LoadInt64(&s.stats.RetriesTotal))
	fmt.Fprintf(w, "athena_circuit_rejects_total %d\n\n", atomic.LoadInt64(&s.stats.CircuitRejects))

	fmt.Fprintf(w, "# HELP athena_circuit_breaker_state Circuit breaker state (0=closed,1=open,2=half_open).\n")
	fmt.Fprintf(w, "# TYPE athena_circuit_breaker_state gauge\n")
	fmt.Fprintf(w, "# HELP athena_circuit_breaker_consecutive_failures Consecutive failures.\n")
	fmt.Fprintf(w, "# TYPE athena_circuit_breaker_consecutive_failures gauge\n")
	for _, snap := range snaps {
		labels := fmt.Sprintf("target=%q", snap.Key)
		var stateVal float64
		switch snap.State {
		case circuit.StateClosed:
			stateVal = 0
		case circuit.StateOpen:
			stateVal = 1
		case circuit.StateHalfOpen:
			stateVal = 2
		}
		fmt.Fprintf(w, "athena_circuit_breaker_state{%s} %d\n", labels, int(stateVal))
		fmt.Fprintf(w, "athena_circuit_breaker_consecutive_failures{%s} %d\n", labels, snap.ConsecutiveFailures)
		fmt.Fprintf(w, "athena_circuit_breaker_successes_total{%s} %d\n", labels, snap.TotalSuccesses)
		fmt.Fprintf(w, "athena_circuit_breaker_failures_total{%s} %d\n", labels, snap.TotalFailures)
		fmt.Fprintf(w, "athena_circuit_breaker_rejections_total{%s} %d\n", labels, snap.TotalRejections)
	}
	fmt.Fprintln(w)

	keys := make([]string, 0, len(snaps))
	for _, s := range snaps {
		keys = append(keys, s.Key)
	}
	sort.Strings(keys)
}
