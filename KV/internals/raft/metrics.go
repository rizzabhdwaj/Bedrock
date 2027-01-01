package raft

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var latencyBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

type nodeMetrics struct {
	registry *prometheus.Registry

	term, hasLeader, lastLog, commitIndex, walFailed prometheus.Gauge
	role                                             *prometheus.GaugeVec
	followerLag                                      *prometheus.GaugeVec
	walSize                                          *prometheus.GaugeVec
	electionsStarted, electionsWon, leaderChanges    prometheus.Counter
	proposals                                        *prometheus.CounterVec
	proposalsInFlight                                prometheus.Gauge
	proposalDuration                                 prometheus.Histogram
	rpcDuration                                      *prometheus.HistogramVec
	rpcFailures                                      *prometheus.CounterVec
	appendRejected                                   *prometheus.CounterVec
	walFsync                                         *prometheus.HistogramVec
}

func newNodeMetrics() *nodeMetrics {
	m := &nodeMetrics{registry: prometheus.NewRegistry()}
	m.term = prometheus.NewGauge(prometheus.GaugeOpts{Name: "bedrock_raft_term", Help: "Current Raft term."})
	m.role = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "bedrock_raft_role", Help: "Whether this node currently has each Raft role."}, []string{"role"})
	m.hasLeader = prometheus.NewGauge(prometheus.GaugeOpts{Name: "bedrock_raft_has_leader", Help: "Whether this node knows a leader."})
	m.lastLog = prometheus.NewGauge(prometheus.GaugeOpts{Name: "bedrock_raft_last_log_index", Help: "Index of the last local Raft log entry."})
	m.commitIndex = prometheus.NewGauge(prometheus.GaugeOpts{Name: "bedrock_raft_commit_index", Help: "Highest committed and applied log index."})
	m.followerLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "bedrock_raft_follower_lag_entries", Help: "Leader log entries not confirmed on a follower."}, []string{"peer"})
	m.walFailed = prometheus.NewGauge(prometheus.GaugeOpts{Name: "bedrock_wal_failed", Help: "Whether this node stopped participating after a WAL error."})
	m.walSize = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "bedrock_wal_size_bytes", Help: "Current WAL file size in bytes."}, []string{"file"})
	m.electionsStarted = prometheus.NewCounter(prometheus.CounterOpts{Name: "bedrock_raft_elections_started_total", Help: "Elections started by this node."})
	m.electionsWon = prometheus.NewCounter(prometheus.CounterOpts{Name: "bedrock_raft_elections_won_total", Help: "Elections won by this node."})
	m.leaderChanges = prometheus.NewCounter(prometheus.CounterOpts{Name: "bedrock_raft_leader_changes_total", Help: "Changes between known non-zero leader IDs."})
	m.proposals = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bedrock_proposals_total", Help: "Client write results on the node that received the request."}, []string{"result"})
	m.proposalsInFlight = prometheus.NewGauge(prometheus.GaugeOpts{Name: "bedrock_proposals_in_flight", Help: "Client writes currently waiting for a result."})
	m.proposalDuration = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "bedrock_proposal_duration_seconds", Help: "Client write request duration in seconds.", Buckets: latencyBuckets})
	m.rpcDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "bedrock_rpc_duration_seconds", Help: "Outgoing Raft RPC duration in seconds.", Buckets: latencyBuckets}, []string{"peer", "type"})
	m.rpcFailures = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bedrock_rpc_failures_total", Help: "Failed outgoing Raft RPCs."}, []string{"peer", "type"})
	m.appendRejected = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bedrock_append_rejected_total", Help: "Append requests rejected by followers."}, []string{"peer"})
	m.walFsync = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "bedrock_wal_fsync_duration_seconds", Help: "WAL sync duration in seconds.", Buckets: latencyBuckets}, []string{"file"})

	m.registry.MustRegister(
		m.term, m.role, m.hasLeader, m.lastLog, m.commitIndex, m.followerLag, m.walFailed, m.walSize,
		m.electionsStarted, m.electionsWon, m.leaderChanges, m.proposals, m.proposalsInFlight,
		m.proposalDuration, m.rpcDuration, m.rpcFailures, m.appendRejected, m.walFsync,
		prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}),
	)
	for _, role := range []string{"follower", "candidate", "leader"} {
		m.role.WithLabelValues(role).Set(0)
	}
	for _, result := range []string{"success", "commit_timeout", "no_leader", "forward_error", "wal_error", "invalid"} {
		m.proposals.WithLabelValues(result).Add(0)
	}
	for _, file := range []string{"log", "metadata"} {
		m.walSize.WithLabelValues(file).Set(0)
	}
	return m
}

func (m *nodeMetrics) handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (n *Node) updateMetricsLocked() {
	m := n.metrics
	m.term.Set(float64(n.term))
	m.role.WithLabelValues("follower").Set(boolFloat(n.role == follower))
	m.role.WithLabelValues("candidate").Set(boolFloat(n.role == candidate))
	m.role.WithLabelValues("leader").Set(boolFloat(n.role == leader))
	m.hasLeader.Set(boolFloat(n.leaderID != 0))
	m.lastLog.Set(float64(len(n.log)))
	m.commitIndex.Set(float64(n.commitIndex))
	m.walFailed.Set(boolFloat(n.walErr != nil))
	if n.role != leader {
		for peer := range n.peers {
			m.followerLag.DeleteLabelValues(strconv.Itoa(peer))
		}
		return
	}
	last := uint64(len(n.log))
	for peer, progress := range n.progress {
		lag := uint64(0)
		if last > progress.matchIndex {
			lag = last - progress.matchIndex
		}
		m.followerLag.WithLabelValues(strconv.Itoa(peer)).Set(float64(lag))
	}
}

func boolFloat(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func observeRPC(m *nodeMetrics, peer int, rpcType string, started time.Time, failed bool) {
	peerLabel := strconv.Itoa(peer)
	m.rpcDuration.WithLabelValues(peerLabel, rpcType).Observe(time.Since(started).Seconds())
	if failed {
		m.rpcFailures.WithLabelValues(peerLabel, rpcType).Inc()
	}
}

func observeFsync(m *nodeMetrics, file string, started time.Time) {
	m.walFsync.WithLabelValues(file).Observe(time.Since(started).Seconds())
}

// RegisterMetrics installs this node's private registry on its HTTP mux.
func (n *Node) RegisterMetrics(mux *http.ServeMux) {
	mux.Handle("GET /metrics", n.metrics.handler())
}
