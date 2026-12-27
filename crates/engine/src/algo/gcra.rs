//! Lock-free Generic Cell Rate Algorithm (GCRA) using a single 64-bit CAS on `state_a`
//! (ADR-0004).

use crate::slab::{HitOutcome, Slab};
use crate::slot::{
    ALGO_GCRA, Slot, VAL56_MASK, diff_u56, pack_state_a, state_a_gen, state_a_val56,
};
use crate::sync::Ordering;
use crate::{EngineError, GcraParams, RateDecision};

#[inline]
const fn ceil_ns_to_ms_u64(ns: u64) -> u64 {
    ns.div_ceil(1_000_000)
}

#[inline]
const fn clamp_u64_to_u32(val: u64) -> u32 {
    if val > u32::MAX as u64 {
        u32::MAX
    } else {
        val as u32
    }
}

/// Evaluates a GCRA check/deduct against `slab` at `now_ns`.
#[inline]
pub(crate) fn check(
    slab: &Slab,
    key_hash: u64,
    params: GcraParams,
    now_ns: u64,
) -> Result<RateDecision, EngineError> {
    let emission_ns = params.emission_interval_ns();
    let dvt_ns = params.dvt_ns();
    let cost = params.cost();
    let increment_ns = emission_ns.saturating_mul(u64::from(cost));

    // Reject impossible requests without touching or polluting the slab (ADR-0003).
    if cost > params.capacity() || increment_ns > dvt_ns {
        return Ok(RateDecision {
            allowed: false,
            remaining: 0,
            retry_after_ms: u32::MAX,
            reset_ms: 0,
        });
    }

    // Zero-cost read-only check: fast-path via probe_readonly if cost == 0.
    if cost == 0 {
        return peek(slab, key_hash, params, now_ns);
    }

    let current_ms = now_ns / 1_000_000;
    let now56 = now_ns & VAL56_MASK;

    slab.probe_or_claim(
        key_hash,
        ALGO_GCRA,
        current_ms,
        |slot, expected_gen, observed_meta| {
            check_existing(
                slot,
                expected_gen,
                observed_meta,
                now56,
                current_ms,
                params,
                dvt_ns,
                increment_ns,
            )
        },
        |new_gen| {
            // Fresh slot: base TAT = now56, increment <= dvt_ns is guaranteed allowed.
            let new_tat = now56.wrapping_add(increment_ns) & VAL56_MASK;
            let remaining = params.div_by_emission(dvt_ns - increment_ns) as u32;
            let reset_ms_u64 = ceil_ns_to_ms_u64(increment_ns);
            let expire_at_ms = current_ms.wrapping_add(reset_ms_u64.max(1));
            (
                pack_state_a(new_gen, new_tat),
                0,
                expire_at_ms,
                RateDecision {
                    allowed: true,
                    remaining,
                    retry_after_ms: 0,
                    reset_ms: clamp_u64_to_u32(reset_ms_u64),
                },
            )
        },
    )
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn check_existing(
    slot: &Slot,
    expected_gen: u8,
    observed_meta: u64,
    now56: u64,
    current_ms: u64,
    params: GcraParams,
    dvt_ns: u64,
    increment_ns: u64,
) -> HitOutcome<RateDecision> {
    let mut cur = slot.state.load_a(Ordering::Acquire);
    loop {
        if state_a_gen(cur) != expected_gen {
            return HitOutcome::Retry;
        }
        let tat = state_a_val56(cur);
        let ahead_signed = diff_u56(tat, now56);
        let ahead_ns = if ahead_signed > 0 {
            ahead_signed as u64
        } else {
            0
        };

        let new_ahead_ns = ahead_ns.saturating_add(increment_ns);
        if new_ahead_ns > dvt_ns {
            let wait_ns = new_ahead_ns - dvt_ns;
            let remaining = params.div_by_emission(dvt_ns.saturating_sub(ahead_ns)) as u32;
            return HitOutcome::Done(RateDecision {
                allowed: false,
                remaining,
                retry_after_ms: clamp_u64_to_u32(ceil_ns_to_ms_u64(wait_ns).max(1)),
                reset_ms: clamp_u64_to_u32(ceil_ns_to_ms_u64(ahead_ns)),
            });
        }

        let base_tat = if ahead_signed > 0 { tat } else { now56 };
        let new_tat = base_tat.wrapping_add(increment_ns) & VAL56_MASK;
        let next = pack_state_a(expected_gen, new_tat);

        match slot
            .state
            .compare_exchange_weak_a(cur, next, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => {
                let reset_ms_u64 = ceil_ns_to_ms_u64(new_ahead_ns);
                let expire_at_ms = current_ms.wrapping_add(reset_ms_u64.max(1));
                Slab::refresh_expiry(slot, observed_meta, expire_at_ms);
                let remaining = params.div_by_emission(dvt_ns - new_ahead_ns) as u32;
                return HitOutcome::Done(RateDecision {
                    allowed: true,
                    remaining,
                    retry_after_ms: 0,
                    reset_ms: clamp_u64_to_u32(reset_ms_u64),
                });
            }
            Err(actual) => cur = actual,
        }
    }
}

/// Read-only GCRA check (never mutates or allocates a slot; used by `cost == 0` and Phase 3 pre-checks).
pub(crate) fn peek(
    slab: &Slab,
    key_hash: u64,
    params: GcraParams,
    now_ns: u64,
) -> Result<RateDecision, EngineError> {
    let emission_ns = params.emission_interval_ns();
    let dvt_ns = params.dvt_ns();
    let cost = params.cost();
    let increment_ns = emission_ns.saturating_mul(u64::from(cost));

    if cost > params.capacity() || increment_ns > dvt_ns {
        return Ok(RateDecision {
            allowed: false,
            remaining: 0,
            retry_after_ms: u32::MAX,
            reset_ms: 0,
        });
    }

    let current_ms = now_ns / 1_000_000;
    let now56 = now_ns & VAL56_MASK;

    let hit = slab.probe_readonly(key_hash, ALGO_GCRA, current_ms, |slot, expected_gen, _| {
        let cur = slot.state.load_a(Ordering::Acquire);
        if state_a_gen(cur) != expected_gen {
            return HitOutcome::Retry;
        }
        let tat = state_a_val56(cur);
        let ahead_signed = diff_u56(tat, now56);
        let ahead_ns = if ahead_signed > 0 {
            ahead_signed as u64
        } else {
            0
        };

        let projected = ahead_ns.saturating_add(increment_ns);
        let reset_ms = clamp_u64_to_u32(ceil_ns_to_ms_u64(ahead_ns));
        if projected > dvt_ns {
            let wait_ns = projected - dvt_ns;
            let remaining = params.div_by_emission(dvt_ns.saturating_sub(ahead_ns)) as u32;
            HitOutcome::Done(RateDecision {
                allowed: false,
                remaining,
                retry_after_ms: clamp_u64_to_u32(ceil_ns_to_ms_u64(wait_ns).max(1)),
                reset_ms,
            })
        } else {
            let remaining = params.div_by_emission(dvt_ns - ahead_ns) as u32;
            HitOutcome::Done(RateDecision {
                allowed: true,
                remaining,
                retry_after_ms: 0,
                reset_ms,
            })
        }
    })?;

    Ok(hit.unwrap_or(RateDecision {
        allowed: true,
        remaining: params.capacity(),
        retry_after_ms: 0,
        reset_ms: 0,
    }))
}

/// Maximum ahead-of-now TAT horizon (`2^53` ns ≈ 104 days) preventing 56-bit signed wrap
/// during unconditional consumption / settlement overages.
const MAX_AHEAD_NS: u64 = 1u64 << 53;

/// Unconditionally consumes `params.cost()` tokens (advancing GCRA TAT even beyond `dvt_ns`).
///
/// Used by Phase 3 `SETTLE` overage debits (ADR-0006) and Envoy RLS `QuotaMode::CONSUME` (ADR-0008).
pub(crate) fn consume_unconditional(
    slab: &Slab,
    key_hash: u64,
    params: GcraParams,
    now_ns: u64,
) -> Result<RateDecision, EngineError> {
    let cost = params.cost();
    if cost == 0 {
        return peek(slab, key_hash, params, now_ns);
    }

    let emission_ns = params.emission_interval_ns();
    let dvt_ns = params.dvt_ns();
    let increment_ns = emission_ns
        .saturating_mul(u64::from(cost))
        .min(MAX_AHEAD_NS);
    let current_ms = now_ns / 1_000_000;
    let now56 = now_ns & VAL56_MASK;

    slab.probe_or_claim(
        key_hash,
        ALGO_GCRA,
        current_ms,
        |slot, expected_gen, observed_meta| {
            let mut cur = slot.state.load_a(Ordering::Acquire);
            loop {
                if state_a_gen(cur) != expected_gen {
                    return HitOutcome::Retry;
                }
                let tat = state_a_val56(cur);
                let ahead_signed = diff_u56(tat, now56);
                let ahead_ns = if ahead_signed > 0 {
                    ahead_signed as u64
                } else {
                    0
                };
                let new_ahead_ns = ahead_ns.saturating_add(increment_ns).min(MAX_AHEAD_NS);
                let new_tat = now56.wrapping_add(new_ahead_ns) & VAL56_MASK;
                let next = pack_state_a(expected_gen, new_tat);

                match slot.state.compare_exchange_weak_a(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        let reset_ms_u64 = ceil_ns_to_ms_u64(new_ahead_ns);
                        let expire_at_ms = current_ms.wrapping_add(reset_ms_u64.max(1));
                        Slab::refresh_expiry(slot, observed_meta, expire_at_ms);
                        let allowed = new_ahead_ns <= dvt_ns;
                        let remaining =
                            params.div_by_emission(dvt_ns.saturating_sub(new_ahead_ns)) as u32;
                        let retry_after_ms = if allowed {
                            0
                        } else {
                            clamp_u64_to_u32(ceil_ns_to_ms_u64(new_ahead_ns - dvt_ns).max(1))
                        };
                        return HitOutcome::Done(RateDecision {
                            allowed,
                            remaining,
                            retry_after_ms,
                            reset_ms: clamp_u64_to_u32(reset_ms_u64),
                        });
                    }
                    Err(actual) => cur = actual,
                }
            }
        },
        |new_gen| {
            let new_ahead_ns = increment_ns;
            let new_tat = now56.wrapping_add(new_ahead_ns) & VAL56_MASK;
            let reset_ms_u64 = ceil_ns_to_ms_u64(new_ahead_ns);
            let expire_at_ms = current_ms.wrapping_add(reset_ms_u64.max(1));
            let allowed = new_ahead_ns <= dvt_ns;
            let remaining = params.div_by_emission(dvt_ns.saturating_sub(new_ahead_ns)) as u32;
            let retry_after_ms = if allowed {
                0
            } else {
                clamp_u64_to_u32(ceil_ns_to_ms_u64(new_ahead_ns - dvt_ns).max(1))
            };
            (
                pack_state_a(new_gen, new_tat),
                0,
                expire_at_ms,
                RateDecision {
                    allowed,
                    remaining,
                    retry_after_ms,
                    reset_ms: clamp_u64_to_u32(reset_ms_u64),
                },
            )
        },
    )
}

/// Lock-free compensating refund subtracting `cost * emission_interval` from GCRA TAT, clamped to `now_ns`.
pub(crate) fn refund(
    slab: &Slab,
    key_hash: u64,
    params: GcraParams,
    now_ns: u64,
) -> Result<bool, EngineError> {
    let cost = params.cost();
    if cost == 0 {
        return Ok(true);
    }
    let emission_ns = params.emission_interval_ns();
    let refund_ns = emission_ns.saturating_mul(u64::from(cost));
    let current_ms = now_ns / 1_000_000;
    let now56 = now_ns & VAL56_MASK;

    let res = slab.probe_readonly(key_hash, ALGO_GCRA, current_ms, |slot, expected_gen, _| {
        let mut cur = slot.state.load_a(Ordering::Acquire);
        loop {
            if state_a_gen(cur) != expected_gen {
                return HitOutcome::Retry;
            }
            let tat = state_a_val56(cur);
            let ahead_signed = diff_u56(tat, now56);
            if ahead_signed <= 0 {
                return HitOutcome::Done(true);
            }
            let ahead_ns = ahead_signed as u64;
            let new_ahead = ahead_ns.saturating_sub(refund_ns);
            let new_tat = now56.wrapping_add(new_ahead) & VAL56_MASK;
            let next = pack_state_a(expected_gen, new_tat);
            match slot
                .state
                .compare_exchange_weak_a(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return HitOutcome::Done(true),
                Err(actual) => cur = actual,
            }
        }
    })?;

    Ok(res.unwrap_or(false))
}
