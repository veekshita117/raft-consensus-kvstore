package main

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type raftMetrics struct {
	reg            *prometheus.Registry
	term           prometheus.Gauge
	role           prometheus.Gauge
	commitIndex    prometheus.Gauge
	elections      prometheus.Counter
	requestLatency *prometheus.HistogramVec
	replicationLag *prometheus.GaugeVec
}

func newRaftMetrics() *raftMetrics {
	reg := prometheus.NewRegistry()
	m := &raftMetrics{
		reg: reg,
		term: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "raft_term",
			Help: "Current Raft term of this node.",
		}),
		role: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "raft_role",
			Help: "Current Raft role (0=Follower, 1=Candidate, 2=Leader).",
		}),
		commitIndex: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "raft_commit_index",
			Help: "Highest log index known to be committed on this node.",
		}),
		elections: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "raft_elections_total",
			Help: "Total number of leader elections started by this node.",
		}),
		requestLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "raft_request_duration_seconds",
			Help:    "Latency distribution of client KVStore RPC requests.",
			Buckets: prometheus.DefBuckets,
		}, []string{"op", "status"}),
		replicationLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "raft_replication_lag_entries",
			Help: "Number of log entries a peer lags behind the leader's last log index.",
		}, []string{"peer_id"}),
	}

	reg.MustRegister(
		m.term,
		m.role,
		m.commitIndex,
		m.elections,
		m.requestLatency,
		m.replicationLag,
	)
	return m
}

func roleGaugeValue(r Role) float64 {
	switch r {
	case Candidate:
		return 1
	case Leader:
		return 2
	default:
		return 0
	}
}

// updateMetrics updates gauge metrics from current server state. Must be called with s.mu held.
func (s *server) updateMetrics() {
	if s.metrics == nil {
		return
	}
	s.metrics.term.Set(float64(s.currentTerm))
	s.metrics.role.Set(roleGaugeValue(s.role))
	s.metrics.commitIndex.Set(float64(s.commitIndex))

	lastIdx := s.lastLogIndex()
	for peerID := range s.peers {
		lag := 0.0
		if s.role == Leader {
			if match, ok := s.matchIndex[peerID]; ok && lastIdx > match {
				lag = float64(lastIdx - match)
			}
		}
		s.metrics.replicationLag.WithLabelValues(strconv.Itoa(peerID)).Set(lag)
	}
}

func (s *server) observeRequest(op string, start time.Time, ok bool) {
	if s.metrics == nil {
		return
	}
	statusLabel := "ok"
	if !ok {
		statusLabel = "error"
	}
	s.metrics.requestLatency.WithLabelValues(op, statusLabel).Observe(time.Since(start).Seconds())
}

func (s *server) metricsHandler() http.Handler {
	if s.metrics == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(s.metrics.reg, promhttp.HandlerOpts{})
}
