//! Lock-free Sliding-Window Counter using a single 128-bit `AtomicU128` CAS over `(state_a, state_b)`
//! (ADR-0004).

use crate::slab::{HitOutcome, Slab};
use crate::slot::{
    ALGO_SLIDING_WINDOW, Slot, VAL56_MASK, diff_u56, pack_state_a, pack_state_b, state_a_gen,
    state_a_val56, state_b_counts,
};
use crate::sync::Ordering;
use crate::{EngineError, RateDecision, SlidingWindowParams};

/// Evaluates the exact rational linear interpolation for a sliding window:
/// `eff_prev * (period_ms - elapsed_ms) + (eff_curr + cost) * period_ms <= limit * period_ms`.
///
/// Uses pure `u64` division on the hot path (`u32::MAX * u32::MAX < u64::MAX`) to avoid
/// software `__udivti3` calls.
#[inline]
fn evaluate_window(
    eff_curr: u32,
    eff_prev: u32,
    cost: u32,
    limit: u32,
    period_ms: u64,
    prev_weight_num: u64,
) -> (bool, u32, u32, u32) {
    let limit_scaled = u64::from(limit) * period_ms;
    let prev_scaled = u64::from(eff_prev) * prev_weight_num;
    let new_curr_u64 = u64::from(eff_curr) + u64::from(cost);
    let curr_scaled = u128::from(new_curr_u64) * u128::from(period_ms);
    let total_scaled = u128::from(prev_scaled) + curr_scaled;
    let prev_used_ceil = prev_scaled.div_ceil(period_ms);

    if total_scaled <= u128::from(limit_scaled) && u32::try_from(new_curr_u64).is_ok() {
        let new_curr = new_curr_u64 as u32;
        let used_ceil = prev_used_ceil.saturating_add(u64::from(new_curr));
        let remaining = limit.saturating_sub(u32::try_from(used_ceil).unwrap_or(u32::MAX));
        let reset_ms = compute_reset_ms(new_curr, eff_prev, period_ms, prev_weight_num);
        (true, remaining, 0, reset_ms)
    } else {
        let used_ceil = prev_used_ceil.saturating_add(u64::from(eff_curr));
        let remaining = limit.saturating_sub(u32::try_from(used_ceil).unwrap_or(u32::MAX));
        let retry_after_ms = compute_retry_after_ms(
            eff_curr,
            eff_prev,
            cost,
            limit,
            period_ms,
            prev_weight_num,
            total_scaled.saturating_sub(u128::from(limit_scaled)),
        );
        let reset_ms = compute_reset_ms(eff_curr, eff_prev, period_ms, prev_weight_num);
        (false, remaining, retry_after_ms, reset_ms)
    }
}

#[inline]
fn compute_reset_ms(curr: u32, prev: u32, period_ms: u64, prev_weight_num: u64) -> u32 {
    let ms = if curr > 0 {
        prev_weight_num.saturating_add(period_ms)
    } else if prev > 0 {
        prev_weight_num
    } else {
        0
    };
    u32::try_from(ms).unwrap_or(u32::MAX)
}

#[inline]
fn compute_retry_after_ms(
    eff_curr: u32,
    eff_prev: u32,
    cost: u32,
    limit: u32,
    period_ms: u64,
    prev_weight_num: u64,
    excess_scaled: u128,
) -> u32 {
    let curr_plus_cost = u128::from(eff_curr) + u128::from(cost);
    let ms: u128 = if curr_plus_cost <= u128::from(limit) && eff_prev > 0 {
        // Need `eff_prev * delta_ms >= excess_scaled` within the current window.
        excess_scaled
            .div_ceil(u128::from(eff_prev))
            .min(u128::from(prev_weight_num))
    } else {
        // Current window already saturated: must roll into the next window (where `eff_curr`
        // becomes `prev` and `curr` resets to 0).
        let next_excess =
            u128::from(eff_curr) * u128::from(period_ms) + u128::from(cost) * u128::from(period_ms);
        let limit_scaled = u128::from(limit) * u128::from(period_ms);
        if next_excess <= limit_scaled || eff_curr == 0 {
            u128::from(prev_weight_num)
        } else {
            let extra = (next_excess - limit_scaled).div_ceil(u128::from(eff_curr));
            u128::from(prev_weight_num) + extra.min(u128::from(period_ms))
        }
    };
    u32::try_from(ms.max(1)).unwrap_or(u32::MAX)
}

#[inline]
fn shift_counts(win_delta: i64, stored_curr: u32, stored_prev: u32) -> (u32, u32) {
    if win_delta <= 0 {
        (stored_curr, stored_prev)
    } else if win_delta == 1 {
        (0, stored_curr)
    } else {
        (0, 0)
    }
}

/// Evaluates a Sliding-Window Counter check/deduct against `slab` at `now_ms`.
pub(crate) fn check(
    slab: &Slab,
    key_hash: u64,
    params: SlidingWindowParams,
    now_ms: u64,
) -> Result<RateDecision, EngineError> {
    // Reject impossible requests without touching or polluting the slab (ADR-0003).
    if params.cost > params.limit {
        return Ok(RateDecision {
            allowed: false,
            remaining: 0,
            retry_after_ms: u32::MAX,
            reset_ms: 0,
        });
    }

    if params.cost == 0 {
        return peek(slab, key_hash, params, now_ms);
    }

    let period_ms = u64::from(params.period_ms);
    let curr_window = (now_ms / period_ms) & VAL56_MASK;
    let elapsed_ms = now_ms % period_ms;
    let prev_weight_num = period_ms - elapsed_ms;
    let ttl_ms = period_ms.saturating_mul(2);

    slab.probe_or_claim(
        key_hash,
        ALGO_SLIDING_WINDOW,
        now_ms,
        |slot, expected_gen, observed_meta| {
            check_existing(
                slot,
                expected_gen,
                observed_meta,
                curr_window,
                now_ms,
                period_ms,
                prev_weight_num,
                ttl_ms,
                params,
            )
        },
        |new_gen| {
            let (allowed, remaining, retry_after_ms, reset_ms) =
                evaluate_window(0, 0, params.cost, params.limit, period_ms, prev_weight_num);
            debug_assert!(allowed);
            let expire_at_ms = now_ms.wrapping_add(ttl_ms);
            (
                pack_state_a(new_gen, curr_window),
                pack_state_b(params.cost, 0),
                expire_at_ms,
                RateDecision {
                    allowed: true,
                    remaining,
                    retry_after_ms,
                    reset_ms,
                },
            )
        },
    )
}

#[allow(clippy::too_many_arguments)]
fn check_existing(
    slot: &Slot,
    expected_gen: u8,
    observed_meta: u64,
    curr_window: u64,
    now_ms: u64,
    period_ms: u64,
    prev_weight_num: u64,
    ttl_ms: u64,
    params: SlidingWindowParams,
) -> HitOutcome<RateDecision> {
    let mut cur = slot.state.load_pair(Ordering::Acquire);
    loop {
        let (state_a, state_b) = cur;
        if state_a_gen(state_a) != expected_gen {
            return HitOutcome::Retry;
        }
        let stored_window = state_a_val56(state_a);
        let (stored_curr, stored_prev) = state_b_counts(state_b);
        let win_delta = diff_u56(curr_window, stored_window);
        let (eff_curr, eff_prev) = shift_counts(win_delta, stored_curr, stored_prev);
        let target_window = if win_delta < 0 {
            stored_window
        } else {
            curr_window
        };

        let (allowed, remaining, retry_after_ms, reset_ms) = evaluate_window(
            eff_curr,
            eff_prev,
            params.cost,
            params.limit,
            period_ms,
            prev_weight_num,
        );

        if !allowed {
            return HitOutcome::Done(RateDecision {
                allowed: false,
                remaining,
                retry_after_ms,
                reset_ms,
            });
        }

        let new_curr = eff_curr + params.cost;
        let next = (
            pack_state_a(expected_gen, target_window),
            pack_state_b(new_curr, eff_prev),
        );

        match slot
            .state
            .compare_exchange_weak_pair(cur, next, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => {
                let expire_at_ms = now_ms.wrapping_add(ttl_ms);
                Slab::refresh_expiry(slot, observed_meta, expire_at_ms);
                return HitOutcome::Done(RateDecision {
                    allowed: true,
                    remaining,
                    retry_after_ms: 0,
                    reset_ms,
                });
            }
            Err(actual) => cur = actual,
        }
    }
}

/// Read-only Sliding-Window Counter check (never allocates or mutates a slot).
pub(crate) fn peek(
    slab: &Slab,
    key_hash: u64,
    params: SlidingWindowParams,
    now_ms: u64,
) -> Result<RateDecision, EngineError> {
    if params.cost > params.limit {
        return Ok(RateDecision {
            allowed: false,
            remaining: 0,
            retry_after_ms: u32::MAX,
            reset_ms: 0,
        });
    }

    let period_ms = u64::from(params.period_ms);
    let curr_window = (now_ms / period_ms) & VAL56_MASK;
    let elapsed_ms = now_ms % period_ms;
    let prev_weight_num = period_ms - elapsed_ms;

    let hit = slab.probe_readonly(
        key_hash,
        ALGO_SLIDING_WINDOW,
        now_ms,
        |slot, expected_gen, _| {
            let (state_a, state_b) = slot.state.load_pair(Ordering::Acquire);
            if state_a_gen(state_a) != expected_gen {
                return HitOutcome::Retry;
            }
            let stored_window = state_a_val56(state_a);
            let (stored_curr, stored_prev) = state_b_counts(state_b);
            let win_delta = diff_u56(curr_window, stored_window);
            let (eff_curr, eff_prev) = shift_counts(win_delta, stored_curr, stored_prev);

            let (allowed, _post_rem, retry_after_ms, reset_ms) = evaluate_window(
                eff_curr,
                eff_prev,
                params.cost,
                params.limit,
                period_ms,
                prev_weight_num,
            );
            // Report current available tokens without subtracting `cost` (read-only peek).
            let prev_scaled = u128::from(eff_prev) * u128::from(prev_weight_num);
            let used_ceil = prev_scaled.div_ceil(u128::from(period_ms)) + u128::from(eff_curr);
            let remaining = params
                .limit
                .saturating_sub(u32::try_from(used_ceil).unwrap_or(u32::MAX));

            HitOutcome::Done(RateDecision {
                allowed,
                remaining,
                retry_after_ms: if allowed { 0 } else { retry_after_ms },
                reset_ms,
            })
        },
    )?;

    Ok(hit.unwrap_or(RateDecision {
        allowed: true,
        remaining: params.limit,
        retry_after_ms: 0,
        reset_ms: 0,
    }))
}

/// Unconditionally consumes `params.cost` tokens in the current sliding window (even if
/// the interpolated count exceeds `params.limit`).
///
/// Used by Phase 3 `SETTLE` overage debits (ADR-0006) and Envoy RLS `QuotaMode::CONSUME` (ADR-0008).
pub(crate) fn consume_unconditional(
    slab: &Slab,
    key_hash: u64,
    params: SlidingWindowParams,
    now_ms: u64,
) -> Result<RateDecision, EngineError> {
    if params.cost == 0 {
        return peek(slab, key_hash, params, now_ms);
    }

    let period_ms = u64::from(params.period_ms);
    let curr_window = (now_ms / period_ms) & VAL56_MASK;
    let elapsed_ms = now_ms % period_ms;
    let prev_weight_num = period_ms - elapsed_ms;
    let ttl_ms = period_ms.saturating_mul(2);

    slab.probe_or_claim(
        key_hash,
        ALGO_SLIDING_WINDOW,
        now_ms,
        |slot, expected_gen, observed_meta| {
            let mut cur = slot.state.load_pair(Ordering::Acquire);
            loop {
                let (state_a, state_b) = cur;
                if state_a_gen(state_a) != expected_gen {
                    return HitOutcome::Retry;
                }
                let stored_window = state_a_val56(state_a);
                let (stored_curr, stored_prev) = state_b_counts(state_b);
                let win_delta = diff_u56(curr_window, stored_window);
                let (eff_curr, eff_prev) = shift_counts(win_delta, stored_curr, stored_prev);
                let target_window = if win_delta < 0 {
                    stored_window
                } else {
                    curr_window
                };

                let (allowed, remaining, retry_after_ms, _) = evaluate_window(
                    eff_curr,
                    eff_prev,
                    params.cost,
                    params.limit,
                    period_ms,
                    prev_weight_num,
                );
                let new_curr = eff_curr.saturating_add(params.cost);
                let next = (
                    pack_state_a(expected_gen, target_window),
                    pack_state_b(new_curr, eff_prev),
                );

                match slot.state.compare_exchange_weak_pair(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        let expire_at_ms = now_ms.wrapping_add(ttl_ms);
                        Slab::refresh_expiry(slot, observed_meta, expire_at_ms);
                        let reset_ms =
                            compute_reset_ms(new_curr, eff_prev, period_ms, prev_weight_num);
                        return HitOutcome::Done(RateDecision {
                            allowed,
                            remaining: if allowed { remaining } else { 0 },
                            retry_after_ms: if allowed { 0 } else { retry_after_ms },
                            reset_ms,
                        });
                    }
                    Err(actual) => cur = actual,
                }
            }
        },
        |new_gen| {
            let (allowed, remaining, retry_after_ms, _) =
                evaluate_window(0, 0, params.cost, params.limit, period_ms, prev_weight_num);
            let reset_ms = compute_reset_ms(params.cost, 0, period_ms, prev_weight_num);
            let expire_at_ms = now_ms.wrapping_add(ttl_ms);
            (
                pack_state_a(new_gen, curr_window),
                pack_state_b(params.cost, 0),
                expire_at_ms,
                RateDecision {
                    allowed,
                    remaining: if allowed { remaining } else { 0 },
                    retry_after_ms: if allowed { 0 } else { retry_after_ms },
                    reset_ms,
                },
            )
        },
    )
}

/// Lock-free compensating refund subtracting `cost` from the current (or just-rolled previous)
/// window counter.
pub(crate) fn refund(
    slab: &Slab,
    key_hash: u64,
    params: SlidingWindowParams,
    now_ms: u64,
) -> Result<bool, EngineError> {
    if params.cost == 0 {
        return Ok(true);
    }

    let period_ms = u64::from(params.period_ms);
    let curr_window = (now_ms / period_ms) & VAL56_MASK;

    let res = slab.probe_readonly(
        key_hash,
        ALGO_SLIDING_WINDOW,
        now_ms,
        |slot, expected_gen, _| {
            let mut cur = slot.state.load_pair(Ordering::Acquire);
            loop {
                let (state_a, state_b) = cur;
                if state_a_gen(state_a) != expected_gen {
                    return HitOutcome::Retry;
                }
                let stored_window = state_a_val56(state_a);
                let (stored_curr, stored_prev) = state_b_counts(state_b);
                let win_delta = diff_u56(curr_window, stored_window);

                let (new_window, new_curr, new_prev) = if win_delta <= 0 {
                    (
                        stored_window,
                        stored_curr.saturating_sub(params.cost),
                        stored_prev,
                    )
                } else if win_delta == 1 {
                    // Window rolled over right between apply and rollback: refund from `prev`.
                    (curr_window, 0, stored_curr.saturating_sub(params.cost))
                } else {
                    return HitOutcome::Done(true);
                };

                let next = (
                    pack_state_a(expected_gen, new_window),
                    pack_state_b(new_curr, new_prev),
                );
                match slot.state.compare_exchange_weak_pair(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return HitOutcome::Done(true),
                    Err(actual) => cur = actual,
                }
            }
        },
    )?;

    Ok(res.unwrap_or(false))
}
