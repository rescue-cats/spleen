//! Atomic Multi-Rule Bundles via Read-Only Pre-Check and Lock-Free Compensating Rollback
//! (ADR-0007).
//!
//! Executes up to `MAX_BUNDLE_RULES` (`32`) stacked rate-limit rules in a single call with
//! zero heap allocations and zero locks:
//! 1. **Pass 1 (Read-Only Pre-Check):** Peeks every rule in deterministic `key_hash` order.
//!    If any rule would deny, immediately returns denied with zero slot mutations.
//! 2. **Pass 2 (Atomic Apply + Compensating Rollback):** Applies each rule in deterministic
//!    order, recording applied indices on the stack. If rule `j` fails due to a concurrent
//!    race after Pass 1, immediately executes lock-free compensating refunds in reverse order
//!    across `0..j-1` and returns denied.

use crate::algo::{gcra, sliding_window};
use crate::hash::normalize_hash;
use crate::slab::Slab;
use crate::{EngineError, GcraParams, RateDecision, SlidingWindowParams};

/// Compile-time stack cap on rules per atomic multi-rule bundle (ADR-0007).
pub const MAX_BUNDLE_RULES: usize = 32;

/// Single rule inside an atomic multi-rule bundle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BundleRule {
    Gcra {
        key_hash: u64,
        params: GcraParams,
    },
    SlidingWindow {
        key_hash: u64,
        params: SlidingWindowParams,
    },
}

impl BundleRule {
    #[inline]
    pub const fn key_hash(&self) -> u64 {
        match *self {
            Self::Gcra { key_hash, .. } | Self::SlidingWindow { key_hash, .. } => {
                normalize_hash(key_hash)
            }
        }
    }

    #[inline]
    const fn is_impossible(&self) -> bool {
        match *self {
            Self::Gcra { params, .. } => params.cost() > params.capacity(),
            Self::SlidingWindow { params, .. } => params.cost > params.limit,
        }
    }
}

/// Aggregate result of evaluating a multi-rule bundle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BundleDecision {
    /// `true` iff every rule in the bundle allowed the request.
    pub allowed: bool,
    /// Index in the caller's `rules` slice of the first denying rule (`None` when allowed).
    pub denied_index: Option<usize>,
    /// Representative rate-limit decision:
    /// - When denied: the denying rule's `RateDecision`.
    /// - When allowed: the tightest `remaining` and longest `reset_ms` across all rules.
    pub decision: RateDecision,
}

/// Sorts `[0..len)` in deterministic `(key_hash, original_index)` order on the stack.
#[inline]
fn build_sorted_order(rules: &[BundleRule]) -> [usize; MAX_BUNDLE_RULES] {
    let mut order = [0usize; MAX_BUNDLE_RULES];
    let len = rules.len();
    for (i, slot) in order.iter_mut().enumerate().take(len) {
        *slot = i;
    }
    // Insertion sort on <= 32 elements: zero allocations, branch-friendly, stable.
    for i in 1..len {
        let idx = order[i];
        let key = rules[idx].key_hash();
        let mut j = i;
        while j > 0 {
            let prev_idx = order[j - 1];
            let prev_key = rules[prev_idx].key_hash();
            if prev_key > key || (prev_key == key && prev_idx > idx) {
                order[j] = prev_idx;
                j -= 1;
            } else {
                break;
            }
        }
        order[j] = idx;
    }
    order
}

#[inline]
fn peek_rule(
    slab: &Slab,
    rule: BundleRule,
    now_ns: u64,
    current_ms: u64,
) -> Result<RateDecision, EngineError> {
    match rule {
        BundleRule::Gcra { key_hash, params } => {
            gcra::peek(slab, normalize_hash(key_hash), params, now_ns)
        }
        BundleRule::SlidingWindow { key_hash, params } => {
            sliding_window::peek(slab, normalize_hash(key_hash), params, current_ms)
        }
    }
}

#[inline]
fn check_rule(
    slab: &Slab,
    rule: BundleRule,
    now_ns: u64,
    current_ms: u64,
) -> Result<RateDecision, EngineError> {
    match rule {
        BundleRule::Gcra { key_hash, params } => {
            gcra::check(slab, normalize_hash(key_hash), params, now_ns)
        }
        BundleRule::SlidingWindow { key_hash, params } => {
            sliding_window::check(slab, normalize_hash(key_hash), params, current_ms)
        }
    }
}

#[inline]
fn consume_rule(
    slab: &Slab,
    rule: BundleRule,
    now_ns: u64,
    current_ms: u64,
) -> Result<RateDecision, EngineError> {
    match rule {
        BundleRule::Gcra { key_hash, params } => {
            gcra::consume_unconditional(slab, normalize_hash(key_hash), params, now_ns)
        }
        BundleRule::SlidingWindow { key_hash, params } => sliding_window::consume_unconditional(
            slab,
            normalize_hash(key_hash),
            params,
            current_ms,
        ),
    }
}

#[inline]
fn refund_rule(slab: &Slab, rule: BundleRule, now_ns: u64, current_ms: u64) {
    match rule {
        BundleRule::Gcra { key_hash, params } => {
            let _ = gcra::refund(slab, normalize_hash(key_hash), params, now_ns);
        }
        BundleRule::SlidingWindow { key_hash, params } => {
            let _ = sliding_window::refund(slab, normalize_hash(key_hash), params, current_ms);
        }
    }
}

fn validate_bundle(
    rules: &[BundleRule],
    out_decisions: Option<&[RateDecision]>,
) -> Result<(), EngineError> {
    if rules.is_empty() {
        return Err(EngineError::InvalidParams(
            "bundle must contain at least 1 rule",
        ));
    }
    if rules.len() > MAX_BUNDLE_RULES {
        return Err(EngineError::BundleTooLarge {
            len: rules.len(),
            max: MAX_BUNDLE_RULES,
        });
    }
    if let Some(out) = out_decisions
        && out.len() < rules.len()
    {
        return Err(EngineError::InvalidParams(
            "out_decisions buffer smaller than rules slice",
        ));
    }
    Ok(())
}

fn reject_impossible_rules(
    slab: &Slab,
    rules: &[BundleRule],
    now_ns: u64,
    current_ms: u64,
    out_decisions: &mut Option<&mut [RateDecision]>,
) -> Result<Option<BundleDecision>, EngineError> {
    let mut impossible_idx: Option<usize> = None;
    for (i, rule) in rules.iter().enumerate() {
        if rule.is_impossible() {
            let dec = RateDecision {
                allowed: false,
                remaining: 0,
                retry_after_ms: u32::MAX,
                reset_ms: 0,
            };
            if let Some(out) = out_decisions.as_mut() {
                out[i] = dec;
            }
            if impossible_idx.is_none() {
                impossible_idx = Some(i);
            }
        }
    }
    let Some(idx) = impossible_idx else {
        return Ok(None);
    };
    if let Some(out) = out_decisions.as_mut() {
        for (i, &rule) in rules.iter().enumerate() {
            if !rule.is_impossible() {
                out[i] = peek_rule(slab, rule, now_ns, current_ms)?;
            }
        }
    }
    Ok(Some(BundleDecision {
        allowed: false,
        denied_index: Some(idx),
        decision: RateDecision {
            allowed: false,
            remaining: 0,
            retry_after_ms: u32::MAX,
            reset_ms: 0,
        },
    }))
}

/// Evaluates and atomically applies `rules` (`1..=32`) via Pass 1 pre-check + Pass 2 apply
/// with lock-free compensating rollback on concurrent race denials.
///
/// Writes each rule's `RateDecision` into `out_decisions[..rules.len()]` when provided.
pub(crate) fn check_bundle(
    slab: &Slab,
    rules: &[BundleRule],
    now_ns: u64,
    mut out_decisions: Option<&mut [RateDecision]>,
) -> Result<BundleDecision, EngineError> {
    validate_bundle(rules, out_decisions.as_deref())?;
    let current_ms = now_ns / 1_000_000;
    let len = rules.len();

    if let Some(rejected) =
        reject_impossible_rules(slab, rules, now_ns, current_ms, &mut out_decisions)?
    {
        return Ok(rejected);
    }

    let order = build_sorted_order(rules);
    let mut local_decisions = [RateDecision {
        allowed: true,
        remaining: 0,
        retry_after_ms: 0,
        reset_ms: 0,
    }; MAX_BUNDLE_RULES];

    // Pass 1: Read-only pre-check across all rules (zero slot mutations).
    let mut first_denied: Option<usize> = None;
    for &idx in &order[..len] {
        let dec = peek_rule(slab, rules[idx], now_ns, current_ms)?;
        local_decisions[idx] = dec;
        if !dec.allowed {
            first_denied = Some(match first_denied {
                None => idx,
                Some(prev) => prev.min(idx),
            });
        }
    }

    if let Some(denied_idx) = first_denied {
        if let Some(ref mut out) = out_decisions {
            out[..len].copy_from_slice(&local_decisions[..len]);
        }
        return Ok(BundleDecision {
            allowed: false,
            denied_index: Some(denied_idx),
            decision: local_decisions[denied_idx],
        });
    }

    // Pass 2: Deterministic apply in `key_hash` order with compensating rollback on race denial.
    let mut applied_count = 0usize;
    for &idx in &order[..len] {
        match check_rule(slab, rules[idx], now_ns, current_ms) {
            Ok(dec) if dec.allowed => {
                local_decisions[idx] = dec;
                applied_count += 1;
            }
            Ok(dec) => {
                // Concurrent race exhausted rule `idx` after Pass 1: roll back `0..applied_count` in reverse!
                for &rollback_idx in order[..applied_count].iter().rev() {
                    refund_rule(slab, rules[rollback_idx], now_ns, current_ms);
                }
                local_decisions[idx] = dec;
                if let Some(ref mut out) = out_decisions {
                    out[..len].copy_from_slice(&local_decisions[..len]);
                }
                return Ok(BundleDecision {
                    allowed: false,
                    denied_index: Some(idx),
                    decision: dec,
                });
            }
            Err(err) => {
                for &rollback_idx in order[..applied_count].iter().rev() {
                    refund_rule(slab, rules[rollback_idx], now_ns, current_ms);
                }
                return Err(err);
            }
        }
    }

    if let Some(ref mut out) = out_decisions {
        out[..len].copy_from_slice(&local_decisions[..len]);
    }

    let mut tightest = local_decisions[0];
    for dec in &local_decisions[1..len] {
        tightest.remaining = tightest.remaining.min(dec.remaining);
        tightest.reset_ms = tightest.reset_ms.max(dec.reset_ms);
    }

    Ok(BundleDecision {
        allowed: true,
        denied_index: None,
        decision: tightest,
    })
}

/// Read-only bundle evaluation without mutating any slot (Envoy `QuotaMode::CHECK`).
pub(crate) fn peek_bundle(
    slab: &Slab,
    rules: &[BundleRule],
    now_ns: u64,
    mut out_decisions: Option<&mut [RateDecision]>,
) -> Result<BundleDecision, EngineError> {
    validate_bundle(rules, out_decisions.as_deref())?;
    let current_ms = now_ns / 1_000_000;
    let len = rules.len();

    let mut first_denied: Option<usize> = None;
    let mut local = [RateDecision {
        allowed: true,
        remaining: 0,
        retry_after_ms: 0,
        reset_ms: 0,
    }; MAX_BUNDLE_RULES];

    for (i, &rule) in rules.iter().enumerate() {
        let dec = peek_rule(slab, rule, now_ns, current_ms)?;
        local[i] = dec;
        if !dec.allowed && first_denied.is_none() {
            first_denied = Some(i);
        }
    }

    if let Some(ref mut out) = out_decisions {
        out[..len].copy_from_slice(&local[..len]);
    }

    if let Some(denied_idx) = first_denied {
        return Ok(BundleDecision {
            allowed: false,
            denied_index: Some(denied_idx),
            decision: local[denied_idx],
        });
    }

    let mut tightest = local[0];
    for dec in &local[1..len] {
        tightest.remaining = tightest.remaining.min(dec.remaining);
        tightest.reset_ms = tightest.reset_ms.max(dec.reset_ms);
    }
    Ok(BundleDecision {
        allowed: true,
        denied_index: None,
        decision: tightest,
    })
}

/// Unconditional bundle consumption without pre-check rejection (Envoy `QuotaMode::CONSUME`).
pub(crate) fn consume_bundle(
    slab: &Slab,
    rules: &[BundleRule],
    now_ns: u64,
    mut out_decisions: Option<&mut [RateDecision]>,
) -> Result<BundleDecision, EngineError> {
    validate_bundle(rules, out_decisions.as_deref())?;
    let current_ms = now_ns / 1_000_000;
    let len = rules.len();
    let order = build_sorted_order(rules);

    let mut first_over: Option<usize> = None;
    let mut local = [RateDecision {
        allowed: true,
        remaining: 0,
        retry_after_ms: 0,
        reset_ms: 0,
    }; MAX_BUNDLE_RULES];

    for &idx in &order[..len] {
        let dec = consume_rule(slab, rules[idx], now_ns, current_ms)?;
        local[idx] = dec;
        if !dec.allowed {
            first_over = Some(match first_over {
                None => idx,
                Some(prev) => prev.min(idx),
            });
        }
    }

    if let Some(ref mut out) = out_decisions {
        out[..len].copy_from_slice(&local[..len]);
    }

    if let Some(over_idx) = first_over {
        return Ok(BundleDecision {
            allowed: false,
            denied_index: Some(over_idx),
            decision: local[over_idx],
        });
    }

    let mut tightest = local[0];
    for dec in &local[1..len] {
        tightest.remaining = tightest.remaining.min(dec.remaining);
        tightest.reset_ms = tightest.reset_ms.max(dec.reset_ms);
    }
    Ok(BundleDecision {
        allowed: true,
        denied_index: None,
        decision: tightest,
    })
}
