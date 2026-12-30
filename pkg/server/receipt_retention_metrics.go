package server

import (
	"github.com/duravela/djob/pkg/scheduler"
	"github.com/prometheus/client_golang/prometheus"
)

// Only in-memory observations reach scrapes. Keep tenant and run IDs out of
// the label space, and report when this member last finished a leader pass.
func instrumentReceiptRetention(reg prometheus.Registerer, cfg *scheduler.JobRetentionConfig) {
	if cfg.ReceiptKeepFor <= 0 {
		return
	}
	gauge := func(suffix, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "djob_job_receipt_retention_" + suffix, Help: help})
		reg.MustRegister(g)
		return g
	}
	retained := gauge("retained_runs", "Charged deletions observed on this member's last completed retention pass")
	eligible := gauge("eligible_runs", "Governed runs eligible to start receipt compaction on this member's last completed pass")
	active := gauge("compacting_runs", "Governed runs with ongoing receipt compaction observed on this member's last completed pass")
	last := gauge("last_scan_timestamp_seconds", "Unix time of this member's last completed receipt retention pass, zero before the first pass")
	prev := cfg.OnReceiptSweep
	cfg.OnReceiptSweep = func(s scheduler.JobReceiptSweep) {
		retained.Set(float64(s.Retained))
		eligible.Set(float64(s.Eligible))
		active.Set(float64(s.InProgress))
		last.Set(float64(s.At.Unix()))
		if prev != nil {
			prev(s)
		}
	}
}
