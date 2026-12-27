//! Pre-allocated, lock-free Prometheus metrics and latency histograms (ADR-0005).
//!
//! Zero heap allocations occur on the request hot path; text exposition formatting
//! runs only when `/metrics` is scraped on the admin port.

use spleen_cluster::ClusterStats;
use spleen_engine::EngineStats;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

/// Upper bounds in microseconds for the pre-allocated log-linear latency histogram.
const LATENCY_BOUNDS_US: [u64; 18] = [
    1, 2, 5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000,
    250_000, 1_000_000,
];

const NUM_BUCKETS: usize = LATENCY_BOUNDS_US.len() + 1; // last bucket is +Inf

/// Lock-free server observability counters and latency histogram.
#[derive(Debug)]
pub struct Metrics {
    binary_allowed: AtomicU64,
    binary_denied: AtomicU64,
    binary_errors: AtomicU64,
    resp_allowed: AtomicU64,
    resp_denied: AtomicU64,
    resp_errors: AtomicU64,
    grpc_allowed: AtomicU64,
    grpc_denied: AtomicU64,
    grpc_errors: AtomicU64,
    rules_reloads: AtomicU64,
    latency_buckets: [AtomicU64; NUM_BUCKETS],
    latency_sum_us: AtomicU64,
    latency_count: AtomicU64,
}

impl Metrics {
    /// Creates zero-initialized pre-allocated metrics.
    pub fn new() -> Self {
        Self {
            binary_allowed: AtomicU64::new(0),
            binary_denied: AtomicU64::new(0),
            binary_errors: AtomicU64::new(0),
            resp_allowed: AtomicU64::new(0),
            resp_denied: AtomicU64::new(0),
            resp_errors: AtomicU64::new(0),
            grpc_allowed: AtomicU64::new(0),
            grpc_denied: AtomicU64::new(0),
            grpc_errors: AtomicU64::new(0),
            rules_reloads: AtomicU64::new(0),
            latency_buckets: core::array::from_fn(|_| AtomicU64::new(0)),
            latency_sum_us: AtomicU64::new(0),
            latency_count: AtomicU64::new(0),
        }
    }

    /// Records a completed binary-protocol batch on the hot path (zero allocations).
    #[inline]
    pub fn record_binary_batch(
        &self,
        allowed: u64,
        denied: u64,
        errors: u64,
        batch_duration_us: u64,
    ) {
        if allowed > 0 {
            self.binary_allowed.fetch_add(allowed, Ordering::Relaxed);
        }
        if denied > 0 {
            self.binary_denied.fetch_add(denied, Ordering::Relaxed);
        }
        if errors > 0 {
            self.binary_errors.fetch_add(errors, Ordering::Relaxed);
        }
        let total = allowed + denied + errors;
        if total > 0 {
            self.observe_latency_us(batch_duration_us, total);
        }
    }

    /// Records a completed RESP batch on the hot path (zero allocations).
    #[inline]
    pub fn record_resp_batch(
        &self,
        allowed: u64,
        denied: u64,
        errors: u64,
        batch_duration_us: u64,
    ) {
        if allowed > 0 {
            self.resp_allowed.fetch_add(allowed, Ordering::Relaxed);
        }
        if denied > 0 {
            self.resp_denied.fetch_add(denied, Ordering::Relaxed);
        }
        if errors > 0 {
            self.resp_errors.fetch_add(errors, Ordering::Relaxed);
        }
        let total = allowed + denied + errors;
        if total > 0 {
            self.observe_latency_us(batch_duration_us, total);
        }
    }

    /// Records a single Envoy RLS v3 gRPC request.
    #[inline]
    pub fn record_grpc_request(&self, allowed: bool, is_error: bool, duration_us: u64) {
        if is_error {
            self.grpc_errors.fetch_add(1, Ordering::Relaxed);
        } else if allowed {
            self.grpc_allowed.fetch_add(1, Ordering::Relaxed);
        } else {
            self.grpc_denied.fetch_add(1, Ordering::Relaxed);
        }
        self.observe_latency_us(duration_us, 1);
    }

    /// Increments the YAML rules hot-reload counter.
    #[inline]
    pub fn record_rules_reload(&self) {
        self.rules_reloads.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn observe_latency_us(&self, duration_us: u64, weight: u64) {
        let mut idx = LATENCY_BOUNDS_US.len();
        for (i, &bound) in LATENCY_BOUNDS_US.iter().enumerate() {
            if duration_us <= bound {
                idx = i;
                break;
            }
        }
        self.latency_buckets[idx].fetch_add(weight, Ordering::Relaxed);
        self.latency_sum_us
            .fetch_add(duration_us.saturating_mul(weight), Ordering::Relaxed);
        self.latency_count.fetch_add(weight, Ordering::Relaxed);
    }

    /// Computes an approximate quantile (`q` in `[0.0, 1.0]`) in microseconds from histogram buckets.
    #[allow(clippy::cast_precision_loss)]
    fn quantile_us(q: f64, counts: &[u64; NUM_BUCKETS], total: u64) -> f64 {
        if total == 0 {
            return 0.0;
        }
        let rank = q * (total as f64);
        let mut cumulative = 0u64;
        let mut lower_bound = 0.0f64;

        for (i, &count) in counts.iter().enumerate() {
            let prev_cum = cumulative;
            cumulative = cumulative.saturating_add(count);
            if (cumulative as f64) >= rank {
                let upper_bound = if i < LATENCY_BOUNDS_US.len() {
                    LATENCY_BOUNDS_US[i] as f64
                } else {
                    LATENCY_BOUNDS_US[LATENCY_BOUNDS_US.len() - 1] as f64
                };
                if count == 0 {
                    return upper_bound;
                }
                let frac = ((rank - (prev_cum as f64)) / (count as f64)).clamp(0.0, 1.0);
                return lower_bound + frac * (upper_bound - lower_bound);
            }
            if i < LATENCY_BOUNDS_US.len() {
                lower_bound = LATENCY_BOUNDS_US[i] as f64;
            }
        }
        LATENCY_BOUNDS_US[LATENCY_BOUNDS_US.len() - 1] as f64
    }

    /// Renders Prometheus text exposition format (called off the hot path on `/metrics` scrape).
    #[allow(clippy::too_many_lines)]
    pub fn render_prometheus(&self, stats: EngineStats, cluster: Option<ClusterStats>) -> String {
        let mut out = String::with_capacity(2048);

        let bin_ok = self.binary_allowed.load(Ordering::Relaxed);
        let bin_deny = self.binary_denied.load(Ordering::Relaxed);
        let bin_err = self.binary_errors.load(Ordering::Relaxed);
        let resp_ok = self.resp_allowed.load(Ordering::Relaxed);
        let resp_deny = self.resp_denied.load(Ordering::Relaxed);
        let resp_err = self.resp_errors.load(Ordering::Relaxed);
        let grpc_ok = self.grpc_allowed.load(Ordering::Relaxed);
        let grpc_deny = self.grpc_denied.load(Ordering::Relaxed);
        let grpc_err = self.grpc_errors.load(Ordering::Relaxed);
        let reloads = self.rules_reloads.load(Ordering::Relaxed);

        let _ = writeln!(
            out,
            "# HELP spleen_requests_total Total rate-limit requests processed."
        );
        let _ = writeln!(out, "# TYPE spleen_requests_total counter");
        let _ = writeln!(
            out,
            "spleen_requests_total{{protocol=\"binary\",result=\"allowed\"}} {bin_ok}"
        );
        let _ = writeln!(
            out,
            "spleen_requests_total{{protocol=\"binary\",result=\"denied\"}} {bin_deny}"
        );
        let _ = writeln!(
            out,
            "spleen_requests_total{{protocol=\"binary\",result=\"error\"}} {bin_err}"
        );
        let _ = writeln!(
            out,
            "spleen_requests_total{{protocol=\"resp\",result=\"allowed\"}} {resp_ok}"
        );
        let _ = writeln!(
            out,
            "spleen_requests_total{{protocol=\"resp\",result=\"denied\"}} {resp_deny}"
        );
        let _ = writeln!(
            out,
            "spleen_requests_total{{protocol=\"resp\",result=\"error\"}} {resp_err}"
        );
        let _ = writeln!(
            out,
            "spleen_requests_total{{protocol=\"grpc\",result=\"allowed\"}} {grpc_ok}"
        );
        let _ = writeln!(
            out,
            "spleen_requests_total{{protocol=\"grpc\",result=\"denied\"}} {grpc_deny}"
        );
        let _ = writeln!(
            out,
            "spleen_requests_total{{protocol=\"grpc\",result=\"error\"}} {grpc_err}"
        );

        let _ = writeln!(
            out,
            "# HELP spleen_slot_evictions_total Total live slab slot evictions."
        );
        let _ = writeln!(out, "# TYPE spleen_slot_evictions_total counter");
        let _ = writeln!(out, "spleen_slot_evictions_total {}", stats.evictions);

        let _ = writeln!(
            out,
            "# HELP spleen_slab_slots_total Pre-allocated 32-byte rate-limit slots."
        );
        let _ = writeln!(out, "# TYPE spleen_slab_slots_total gauge");
        let _ = writeln!(out, "spleen_slab_slots_total {}", stats.total_slots);

        let _ = writeln!(
            out,
            "# HELP spleen_slab_bytes Pre-allocated fixed slab memory in bytes."
        );
        let _ = writeln!(out, "# TYPE spleen_slab_bytes gauge");
        let _ = writeln!(out, "spleen_slab_bytes {}", stats.slab_bytes);

        let _ = writeln!(
            out,
            "# HELP spleen_lease_slots_total Pre-allocated 32-byte lease slots."
        );
        let _ = writeln!(out, "# TYPE spleen_lease_slots_total gauge");
        let _ = writeln!(out, "spleen_lease_slots_total {}", stats.lease_slots);

        let _ = writeln!(
            out,
            "# HELP spleen_lease_bytes Pre-allocated dedicated lease slab memory in bytes."
        );
        let _ = writeln!(out, "# TYPE spleen_lease_bytes gauge");
        let _ = writeln!(out, "spleen_lease_bytes {}", stats.lease_bytes);

        let _ = writeln!(
            out,
            "# HELP spleen_lease_reclaims_total Expired semaphore leases reclaimed lazily."
        );
        let _ = writeln!(out, "# TYPE spleen_lease_reclaims_total counter");
        let _ = writeln!(out, "spleen_lease_reclaims_total {}", stats.lease_reclaims);

        let _ = writeln!(
            out,
            "# HELP spleen_rules_reloads_total Successful hot-reloads of YAML descriptor rules."
        );
        let _ = writeln!(out, "# TYPE spleen_rules_reloads_total counter");
        let _ = writeln!(out, "spleen_rules_reloads_total {reloads}");

        if let Some(cs) = cluster {
            let _ = writeln!(
                out,
                "# HELP spleen_cluster_members Live SWIM cluster members in the active Maglev ring."
            );
            let _ = writeln!(out, "# TYPE spleen_cluster_members gauge");
            let _ = writeln!(out, "spleen_cluster_members {}", cs.live_members);
            let _ = writeln!(out, "spleen_cluster_ring_epoch {}", cs.ring_epoch);
            let _ = writeln!(
                out,
                "spleen_cluster_forwarded_total {}",
                cs.forwarded_requests
            );
            let _ = writeln!(
                out,
                "spleen_cluster_lease_hits_total {}",
                cs.local_lease_hits
            );
            let _ = writeln!(
                out,
                "spleen_cluster_lease_grants_total {}",
                cs.lease_grants_fetched
            );
            let _ = writeln!(
                out,
                "spleen_cluster_crdt_requests_total {}",
                cs.crdt_requests
            );
            let _ = writeln!(
                out,
                "spleen_cluster_degraded_total{{mode=\"local_fallback\"}} {}",
                cs.degraded_fallbacks
            );
            let _ = writeln!(
                out,
                "spleen_cluster_degraded_total{{mode=\"fail_open\"}} {}",
                cs.degraded_fail_open
            );
            let _ = writeln!(
                out,
                "spleen_cluster_degraded_total{{mode=\"fail_closed\"}} {}",
                cs.degraded_fail_closed
            );
        }

        self.render_histogram(&mut out);
        out
    }

    fn render_histogram(&self, out: &mut String) {
        let mut raw_counts = [0u64; NUM_BUCKETS];
        for (i, atom) in self.latency_buckets.iter().enumerate() {
            raw_counts[i] = atom.load(Ordering::Relaxed);
        }
        let total = self.latency_count.load(Ordering::Relaxed);
        let sum_us = self.latency_sum_us.load(Ordering::Relaxed);

        let _ = writeln!(
            out,
            "# HELP spleen_request_duration_microseconds Request handling duration in microseconds."
        );
        let _ = writeln!(out, "# TYPE spleen_request_duration_microseconds histogram");
        let mut cumulative = 0u64;
        for (i, &bound) in LATENCY_BOUNDS_US.iter().enumerate() {
            cumulative = cumulative.saturating_add(raw_counts[i]);
            let _ = writeln!(
                out,
                "spleen_request_duration_microseconds_bucket{{le=\"{bound}\"}} {cumulative}"
            );
        }
        cumulative = cumulative.saturating_add(raw_counts[LATENCY_BOUNDS_US.len()]);
        let _ = writeln!(
            out,
            "spleen_request_duration_microseconds_bucket{{le=\"+Inf\"}} {cumulative}"
        );
        let _ = writeln!(out, "spleen_request_duration_microseconds_sum {sum_us}");
        let _ = writeln!(out, "spleen_request_duration_microseconds_count {total}");

        let p50 = Self::quantile_us(0.50, &raw_counts, total);
        let p99 = Self::quantile_us(0.99, &raw_counts, total);
        let p999 = Self::quantile_us(0.999, &raw_counts, total);
        let _ = writeln!(
            out,
            "# HELP spleen_request_duration_microseconds_quantile Estimated latency quantiles in microseconds."
        );
        let _ = writeln!(
            out,
            "# TYPE spleen_request_duration_microseconds_quantile gauge"
        );
        let _ = writeln!(
            out,
            "spleen_request_duration_microseconds_quantile{{quantile=\"0.5\"}} {p50:.2}"
        );
        let _ = writeln!(
            out,
            "spleen_request_duration_microseconds_quantile{{quantile=\"0.99\"}} {p99:.2}"
        );
        let _ = writeln!(
            out,
            "spleen_request_duration_microseconds_quantile{{quantile=\"0.999\"}} {p999:.2}"
        );
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}
