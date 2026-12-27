//! Envoy RLS v3 gRPC adapter and lock-free `ArcSwap` YAML rules hot-reloader (ADR-0008).

use crate::metrics::Metrics;
use arc_swap::ArcSwap;
use prost_types::Duration;
use spleen_engine::{
    BundleRule, Clock, Engine, GcraParams, KeyHasher, MAX_BUNDLE_RULES, MonotonicClock,
    RateDecision, SlidingWindowParams,
};
use spleen_proto::envoy::{
    DescriptorStatus, HeaderValue, QuotaMode, RateLimitRequest, RateLimitResponse,
    RateLimitService, ResponseCode, ResponseRateLimit,
};
use spleen_proto::rules::{MatchedRule, RuleAlgorithm, RuleSet, visit_canonical_key_parts};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::watch;
use tonic::{Request, Response, Status};

/// Envoy `envoy.service.ratelimit.v3.RateLimitService` implementation backed by `Engine`
/// and a lock-free `ArcSwap<RuleSet>`.
#[derive(Debug, Clone)]
pub struct EnvoyRlsService {
    engine: Arc<Engine<MonotonicClock>>,
    rules: Arc<ArcSwap<RuleSet>>,
    metrics: Arc<Metrics>,
}

impl EnvoyRlsService {
    /// Creates a new Envoy RLS v3 service sharing the daemon's `Engine`, `RuleSet`, and `Metrics`.
    pub fn new(
        engine: Arc<Engine<MonotonicClock>>,
        rules: Arc<ArcSwap<RuleSet>>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            engine,
            rules,
            metrics,
        }
    }
}

#[derive(Clone, Copy)]
struct PendingMatch<'a> {
    descriptor_index: usize,
    matched: MatchedRule<'a>,
    key_hash: u64,
    cost: u32,
    is_negative_hits: bool,
}

#[tonic::async_trait]
impl RateLimitService for EnvoyRlsService {
    async fn should_rate_limit(
        &self,
        request: Request<RateLimitRequest>,
    ) -> Result<Response<RateLimitResponse>, Status> {
        let start_ns = self.engine.clock().now_ns();
        let req = request.into_inner();
        let quota_mode_i32 = req.quota_mode;
        let quota_mode = QuotaMode::try_from(quota_mode_i32).unwrap_or(QuotaMode::Default);

        if req.domain.is_empty() {
            self.metrics.record_grpc_request(false, true, 0);
            return Err(Status::invalid_argument(
                "RateLimitRequest.domain is required",
            ));
        }

        let ruleset = self.rules.load();
        let default_hits = if req.hits_addend == 0 {
            1
        } else {
            req.hits_addend
        };

        // Match descriptors and stream-hash canonical keys on the stack with zero heap allocations.
        let mut pending: [Option<PendingMatch<'_>>; MAX_BUNDLE_RULES] = [None; MAX_BUNDLE_RULES];
        let mut pending_len = 0usize;

        for (i, desc) in req.descriptors.iter().enumerate() {
            if let Some(matched) = ruleset.match_descriptor(&req.domain, desc) {
                if pending_len >= MAX_BUNDLE_RULES {
                    self.metrics.record_grpc_request(false, true, 0);
                    return Err(Status::invalid_argument(format!(
                        "matched descriptor count exceeds MAX_BUNDLE_RULES ({MAX_BUNDLE_RULES})"
                    )));
                }
                let mut hasher = KeyHasher::new();
                visit_canonical_key_parts(&req.domain, desc, |chunk| hasher.update(chunk));
                let key_hash = hasher.finish();
                let cost = match desc.hits_addend {
                    Some(v) => u32::try_from(v).unwrap_or(u32::MAX),
                    None => default_hits,
                };
                pending[pending_len] = Some(PendingMatch {
                    descriptor_index: i,
                    matched,
                    key_hash,
                    cost,
                    is_negative_hits: desc.is_negative_hits,
                });
                pending_len += 1;
            }
        }

        let mut statuses = vec![
            DescriptorStatus {
                code: ResponseCode::Ok as i32,
                current_limit: None,
                limit_remaining: 0,
                duration_until_reset: None,
                quota: None,
                shadow_over_limit: false,
            };
            req.descriptors.len()
        ];

        if pending_len == 0 {
            let dur_us = self.engine.clock().now_ns().saturating_sub(start_ns) / 1_000;
            self.metrics.record_grpc_request(true, false, dur_us);
            return Ok(Response::new(RateLimitResponse {
                overall_code: ResponseCode::Ok as i32,
                statuses,
                response_headers_to_add: Vec::new(),
                request_headers_to_add: Vec::new(),
                raw_body: Vec::new(),
                dynamic_metadata: None,
                quota_mode: quota_mode_i32,
                request_headers_to_remove: Vec::new(),
            }));
        }

        let eval_result =
            self.evaluate_pending(&pending[..pending_len], quota_mode, start_ns, &mut statuses);

        let (overall_code, headers) = match eval_result {
            Ok(v) => v,
            Err(status) => {
                let dur_us = self.engine.clock().now_ns().saturating_sub(start_ns) / 1_000;
                self.metrics.record_grpc_request(false, true, dur_us);
                return Err(*status);
            }
        };

        let dur_us = self.engine.clock().now_ns().saturating_sub(start_ns) / 1_000;
        self.metrics
            .record_grpc_request(overall_code == ResponseCode::Ok, false, dur_us);

        Ok(Response::new(RateLimitResponse {
            overall_code: overall_code as i32,
            statuses,
            response_headers_to_add: headers,
            request_headers_to_add: Vec::new(),
            raw_body: Vec::new(),
            dynamic_metadata: None,
            quota_mode: quota_mode_i32,
            request_headers_to_remove: Vec::new(),
        }))
    }
}

/// Placeholder rule used to initialize the fixed-size stack bundle array without `unsafe`.
const EMPTY_BUNDLE_RULE: BundleRule = BundleRule::SlidingWindow {
    key_hash: 1,
    params: SlidingWindowParams {
        limit: 1,
        period_ms: 1,
        cost: 0,
    },
};

impl EnvoyRlsService {
    #[allow(clippy::too_many_lines)]
    fn evaluate_pending(
        &self,
        pending: &[Option<PendingMatch<'_>>],
        quota_mode: QuotaMode,
        now_ns: u64,
        statuses: &mut [DescriptorStatus],
    ) -> Result<(ResponseCode, Vec<HeaderValue>), Box<Status>> {
        let mut bundle_rules = [EMPTY_BUNDLE_RULE; MAX_BUNDLE_RULES];
        let mut bundle_map = [0usize; MAX_BUNDLE_RULES];
        let mut bundle_len = 0usize;

        // Handle negative-hits refunds individually first (never blocks admission).
        for (p_idx, slot) in pending.iter().enumerate() {
            let Some(item) = *slot else {
                continue;
            };
            let limit = item.matched.limit;
            let period_ms = limit.unit.period_ms();

            if item.is_negative_hits {
                let dec = self.apply_negative_hits(item.key_hash, limit, period_ms, item.cost)?;
                statuses[item.descriptor_index] = build_descriptor_status(&item, dec);
                continue;
            }

            let rule = match limit.algorithm {
                RuleAlgorithm::Gcra => {
                    let params =
                        GcraParams::new(limit.requests_per_unit, period_ms, limit.burst, item.cost)
                            .map_err(|e| Box::new(Status::invalid_argument(e.to_string())))?;
                    BundleRule::Gcra {
                        key_hash: item.key_hash,
                        params,
                    }
                }
                RuleAlgorithm::SlidingWindow => {
                    let params =
                        SlidingWindowParams::new(limit.requests_per_unit, period_ms, item.cost)
                            .map_err(|e| Box::new(Status::invalid_argument(e.to_string())))?;
                    BundleRule::SlidingWindow {
                        key_hash: item.key_hash,
                        params,
                    }
                }
            };
            bundle_rules[bundle_len] = rule;
            bundle_map[bundle_len] = p_idx;
            bundle_len += 1;
        }

        let mut decisions = [RateDecision {
            allowed: true,
            remaining: 0,
            retry_after_ms: 0,
            reset_ms: 0,
        }; MAX_BUNDLE_RULES];

        if bundle_len > 0 {
            let rules_slice = &bundle_rules[..bundle_len];
            let out_slice = &mut decisions[..bundle_len];
            match quota_mode {
                QuotaMode::Default | QuotaMode::CheckAndConsume => {
                    self.engine
                        .check_bundle_at(rules_slice, now_ns, Some(out_slice))
                        .map_err(|e| Box::new(Status::internal(e.to_string())))?;
                }
                QuotaMode::Check => {
                    self.engine
                        .peek_bundle_at(rules_slice, now_ns, Some(out_slice))
                        .map_err(|e| Box::new(Status::internal(e.to_string())))?;
                }
                QuotaMode::Consume => {
                    self.engine
                        .consume_bundle_at(rules_slice, now_ns, Some(out_slice))
                        .map_err(|e| Box::new(Status::internal(e.to_string())))?;
                }
            }
        }

        let mut overall_over_limit = false;
        let mut header_limit: Option<u32> = None;
        let mut header_remaining = u32::MAX;
        let mut header_reset_ms = 0u32;
        let mut header_retry_ms = 0u32;

        for (b_idx, &p_idx) in bundle_map.iter().enumerate().take(bundle_len) {
            let Some(item) = pending[p_idx] else {
                continue;
            };
            let dec = decisions[b_idx];
            statuses[item.descriptor_index] = build_descriptor_status(&item, dec);

            if !dec.allowed && !item.matched.limit.shadow_mode {
                overall_over_limit = true;
                header_retry_ms = header_retry_ms.max(dec.retry_after_ms);
            }
            if dec.remaining < header_remaining {
                header_remaining = dec.remaining;
                header_limit = Some(item.matched.limit.requests_per_unit);
            }
            header_reset_ms = header_reset_ms.max(dec.reset_ms);
        }

        // In CONSUME mode, Envoy only reports consumption; response code is OK unless strict check.
        let overall_code = if overall_over_limit && quota_mode != QuotaMode::Consume {
            ResponseCode::OverLimit
        } else {
            ResponseCode::Ok
        };

        let mut headers = Vec::with_capacity(4);
        if let Some(lim) = header_limit {
            headers.push(header_kv("x-ratelimit-limit", lim.to_string()));
            headers.push(header_kv(
                "x-ratelimit-remaining",
                header_remaining.to_string(),
            ));
            headers.push(header_kv(
                "x-ratelimit-reset",
                header_reset_ms.div_ceil(1_000).to_string(),
            ));
        }
        if overall_code == ResponseCode::OverLimit && header_retry_ms > 0 {
            headers.push(header_kv(
                "retry-after",
                header_retry_ms.div_ceil(1_000).max(1).to_string(),
            ));
        }

        Ok((overall_code, headers))
    }

    fn apply_negative_hits(
        &self,
        key_hash: u64,
        limit: spleen_proto::rules::RuleLimit,
        period_ms: u32,
        cost: u32,
    ) -> Result<RateDecision, Box<Status>> {
        match limit.algorithm {
            RuleAlgorithm::Gcra => {
                let params = GcraParams::new(limit.requests_per_unit, period_ms, limit.burst, cost)
                    .map_err(|e| Box::new(Status::invalid_argument(e.to_string())))?;
                let _ = self
                    .engine
                    .refund_gcra(key_hash, params)
                    .map_err(|e| Box::new(Status::internal(e.to_string())))?;
                let peek_p = GcraParams::new(limit.requests_per_unit, period_ms, limit.burst, 0)
                    .map_err(|e| Box::new(Status::invalid_argument(e.to_string())))?;
                self.engine
                    .peek_gcra(key_hash, peek_p)
                    .map_err(|e| Box::new(Status::internal(e.to_string())))
            }
            RuleAlgorithm::SlidingWindow => {
                let params = SlidingWindowParams::new(limit.requests_per_unit, period_ms, cost)
                    .map_err(|e| Box::new(Status::invalid_argument(e.to_string())))?;
                let _ = self
                    .engine
                    .refund_sliding_window(key_hash, params)
                    .map_err(|e| Box::new(Status::internal(e.to_string())))?;
                let peek_p = SlidingWindowParams::new(limit.requests_per_unit, period_ms, 0)
                    .map_err(|e| Box::new(Status::invalid_argument(e.to_string())))?;
                self.engine
                    .peek_sliding_window(key_hash, peek_p)
                    .map_err(|e| Box::new(Status::internal(e.to_string())))
            }
        }
    }
}

fn build_descriptor_status(item: &PendingMatch<'_>, dec: RateDecision) -> DescriptorStatus {
    let lim = item.matched.limit;
    let is_shadow_over = !dec.allowed && lim.shadow_mode;
    let code = if dec.allowed || lim.shadow_mode {
        ResponseCode::Ok
    } else {
        ResponseCode::OverLimit
    };
    DescriptorStatus {
        code: code as i32,
        current_limit: Some(ResponseRateLimit {
            name: item.matched.name.to_owned(),
            requests_per_unit: lim.requests_per_unit,
            unit: lim.unit.to_response_unit() as i32,
            unit_multiplier: None,
        }),
        limit_remaining: dec.remaining,
        duration_until_reset: Some(Duration {
            seconds: i64::from(dec.reset_ms / 1_000),
            nanos: ((dec.reset_ms % 1_000) * 1_000_000) as i32,
        }),
        quota: None,
        shadow_over_limit: is_shadow_over,
    }
}

fn header_kv(key: &str, value: String) -> HeaderValue {
    HeaderValue {
        key: key.to_string(),
        value,
        raw_value: Vec::new(),
    }
}

/// Spawns a background task that hot-reloads `path` into `rules` via lock-free `ArcSwap`
/// whenever the file's modification timestamp changes or `SIGHUP` is received.
pub fn spawn_rules_reloader(
    path: PathBuf,
    poll_interval_ms: u64,
    rules: Arc<ArcSwap<RuleSet>>,
    metrics: Arc<Metrics>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_mtime = file_mtime(&path);
        let mut interval =
            tokio::time::interval(std::time::Duration::from_millis(poll_interval_ms.max(50)));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        #[cfg(unix)]
        let mut sighup =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();

        loop {
            #[cfg(unix)]
            let triggered = tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = interval.tick() => {
                    let cur = file_mtime(&path);
                    if cur == last_mtime {
                        false
                    } else {
                        last_mtime = cur;
                        true
                    }
                }
                () = async {
                    if let Some(ref mut sig) = sighup {
                        let _ = sig.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    last_mtime = file_mtime(&path);
                    true
                }
            };

            #[cfg(not(unix))]
            let triggered = tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = interval.tick() => {
                    let cur = file_mtime(&path);
                    if cur == last_mtime {
                        false
                    } else {
                        last_mtime = cur;
                        true
                    }
                }
            };

            if triggered {
                match RuleSet::from_yaml_file(&path) {
                    Ok(new_set) => {
                        rules.store(Arc::new(new_set));
                        metrics.record_rules_reload();
                    }
                    Err(err) => {
                        eprintln!(
                            "spleen rules reload failed for {} (keeping previous rules): {err}",
                            path.display()
                        );
                    }
                }
            }
        }
    })
}

fn file_mtime(path: &std::path::Path) -> Option<SystemTime> {
    std::fs::metadata(path).ok()?.modified().ok()
}
