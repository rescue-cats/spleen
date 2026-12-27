//! Monotonic clock abstraction and deterministic test clock (ADR-0003).

use crate::sync::{AtomicU64, Ordering};
use std::time::Instant;

/// Abstraction over a strictly monotonic time source in nanoseconds.
///
/// The engine never reads wall-clock `SystemTime` directly, avoiding NTP backward-jump
/// hazards and enabling deterministic clock-rollover testing.
pub trait Clock: Send + Sync {
    /// Returns monotonic elapsed nanoseconds since an arbitrary process-local origin.
    fn now_ns(&self) -> u64;

    /// Returns monotonic elapsed milliseconds derived from `now_ns()`.
    #[inline]
    fn now_ms(&self) -> u64 {
        self.now_ns() / 1_000_000
    }
}

/// Production clock backed by calibrated `x86_64` Invariant TSC (`rdtsc`) when supported by
/// `cpuid`, automatically falling back to `std::time::Instant` (`CLOCK_MONOTONIC`).
#[derive(Debug, Clone, Copy)]
pub struct MonotonicClock {
    origin: Instant,
    #[cfg(all(target_arch = "x86_64", not(loom)))]
    origin_tsc: u64,
    /// Fixed-point nanoseconds per TSC tick with 32 fractional bits (`0` = use `Instant` fallback).
    #[cfg(all(target_arch = "x86_64", not(loom)))]
    scale_fp32: u64,
}

impl MonotonicClock {
    /// Creates a new monotonic clock anchored at the current instant.
    pub fn new() -> Self {
        let origin = Instant::now();
        #[cfg(all(target_arch = "x86_64", not(loom)))]
        {
            if let Some((origin_tsc, scale_fp32)) = calibrate_invariant_tsc() {
                return Self {
                    origin,
                    origin_tsc,
                    scale_fp32,
                };
            }
            Self {
                origin,
                origin_tsc: 0,
                scale_fp32: 0,
            }
        }
        #[cfg(not(all(target_arch = "x86_64", not(loom))))]
        {
            Self { origin }
        }
    }
}

impl Default for MonotonicClock {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for MonotonicClock {
    #[inline]
    fn now_ns(&self) -> u64 {
        #[cfg(all(target_arch = "x86_64", not(loom)))]
        if self.scale_fp32 != 0 {
            // SAFETY: `rdtsc` is a baseline `x86_64` instruction available on all 64-bit x86 CPUs;
            // `scale_fp32 != 0` guarantees Invariant TSC was verified via `cpuid` at construction.
            let tsc = unsafe { core::arch::x86_64::_rdtsc() };
            let delta = tsc.saturating_sub(self.origin_tsc);
            return ((u128::from(delta) * u128::from(self.scale_fp32)) >> 32) as u64;
        }
        // `as_nanos()` wraps u64 only after ~584 years of continuous uptime.
        self.origin.elapsed().as_nanos() as u64
    }
}

/// Detects `x86_64` Invariant TSC via `cpuid` and calibrates a 32-bit fixed-point `ns/tick` scale.
#[cfg(all(target_arch = "x86_64", not(loom)))]
fn calibrate_invariant_tsc() -> Option<(u64, u64)> {
    use core::arch::x86_64::{__cpuid, _rdtsc};
    use std::time::Duration;

    let max_ext = __cpuid(0x8000_0000).eax;
    let has_invariant_tsc = max_ext >= 0x8000_0007 && (__cpuid(0x8000_0007).edx & (1 << 8)) != 0;
    if !has_invariant_tsc {
        return None;
    }

    let max_leaf = __cpuid(0).eax;
    let cpuid_scale = if max_leaf >= 0x15 {
        let leaf = __cpuid(0x15);
        if leaf.eax != 0 && leaf.ebx != 0 && leaf.ecx != 0 {
            let tsc_hz = (u128::from(leaf.ecx) * u128::from(leaf.ebx)) / u128::from(leaf.eax);
            tsc_hz_to_scale(tsc_hz)
        } else {
            None
        }
    } else {
        None
    };

    if let Some(scale) = cpuid_scale {
        // SAFETY: `rdtsc` is a baseline `x86_64` instruction.
        let origin_tsc = unsafe { _rdtsc() };
        return Some((origin_tsc, scale));
    }

    // Calibrate against `CLOCK_MONOTONIC` over a 2ms window when CPUID 0x15 omits crystal Hz.
    let t0 = Instant::now();
    // SAFETY: `rdtsc` is a baseline `x86_64` instruction.
    let c0 = unsafe { _rdtsc() };
    let target = Duration::from_millis(2);
    while t0.elapsed() < target {
        core::hint::spin_loop();
    }
    let dt_ns = t0.elapsed().as_nanos();
    // SAFETY: `rdtsc` is a baseline `x86_64` instruction.
    let c1 = unsafe { _rdtsc() };
    let dc = c1.wrapping_sub(c0);
    if dc == 0 || dt_ns == 0 {
        return None;
    }

    // Sanity-check implied TSC frequency is within [100 MHz, 20 GHz].
    let tsc_hz = (u128::from(dc) * 1_000_000_000u128) / dt_ns;
    let scale = tsc_hz_to_scale(tsc_hz)?;
    Some((c1, scale))
}

#[cfg(all(target_arch = "x86_64", not(loom)))]
fn tsc_hz_to_scale(tsc_hz: u128) -> Option<u64> {
    if !(100_000_000..=20_000_000_000).contains(&tsc_hz) {
        return None;
    }
    let scale = (1_000_000_000u128 << 32) / tsc_hz;
    let scale_u64 = u64::try_from(scale).ok()?;
    if scale_u64 == 0 {
        None
    } else {
        Some(scale_u64)
    }
}

/// Deterministic atomic clock for unit tests, rollover tests, and `loom` models.
#[derive(Debug)]
pub struct FakeClock {
    now_ns: AtomicU64,
}

impl FakeClock {
    /// Creates a `FakeClock` starting at `initial_ns` nanoseconds.
    #[inline]
    pub fn new(initial_ns: u64) -> Self {
        Self {
            now_ns: AtomicU64::new(initial_ns),
        }
    }

    /// Sets the clock to an exact nanosecond value.
    #[inline]
    pub fn set_ns(&self, ns: u64) {
        self.now_ns.store(ns, Ordering::Release);
    }

    /// Advances the clock by `delta_ns` nanoseconds (wrapping on `u64` overflow).
    #[inline]
    pub fn advance_ns(&self, delta_ns: u64) {
        self.now_ns.fetch_add(delta_ns, Ordering::AcqRel);
    }

    /// Advances the clock by `delta_ms` milliseconds.
    #[inline]
    pub fn advance_ms(&self, delta_ms: u64) {
        self.advance_ns(delta_ms.wrapping_mul(1_000_000));
    }
}

impl Default for FakeClock {
    #[inline]
    fn default() -> Self {
        Self::new(0)
    }
}

impl Clock for FakeClock {
    #[inline]
    fn now_ns(&self) -> u64 {
        self.now_ns.load(Ordering::Acquire)
    }
}
