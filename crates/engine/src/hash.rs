//! Zero-allocation 64-bit XXH3 key hashing (ADR-0002).

use core::fmt;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

/// Unit separator separating `namespace` and `key` during streaming hash evaluation
/// to prevent prefix/boundary ambiguity (`("ab", "c")` vs `("a", "bc")`).
const NAMESPACE_SEP: [u8; 1] = [0x1F];

/// Normalizes a raw 64-bit hash so `0` (reserved for empty slab slots) is remapped to `1`.
#[inline]
pub const fn normalize_hash(raw: u64) -> u64 {
    if raw == 0 { 1 } else { raw }
}

/// Zero-allocation streaming 64-bit XXH3 key hasher producing bit-for-bit identical digests
/// to [`hash_bytes`] on the concatenated byte stream (ADR-0002).
pub struct KeyHasher {
    inner: Xxh3,
}

impl fmt::Debug for KeyHasher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyHasher").finish_non_exhaustive()
    }
}

impl Default for KeyHasher {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl KeyHasher {
    /// Creates a new streaming 64-bit XXH3 key hasher on the stack.
    #[inline]
    pub fn new() -> Self {
        Self { inner: Xxh3::new() }
    }

    /// Feeds `bytes` into the streaming hash state with zero heap allocations.
    #[inline]
    pub fn update(&mut self, bytes: &[u8]) {
        self.inner.update(bytes);
    }

    /// Finalizes the streaming digest, remapping `0` to `1` so `0` stays reserved for empty slots.
    #[inline]
    pub fn finish(self) -> u64 {
        normalize_hash(self.inner.digest())
    }
}

/// Computes the canonical 64-bit XXH3 key hash for `(namespace, key)` with zero heap allocations.
///
/// The returned hash is guaranteed non-zero (`0` is remapped to `1`).
#[inline]
pub fn hash_key(namespace: &[u8], key: &[u8]) -> u64 {
    let mut hasher = KeyHasher::new();
    hasher.update(namespace);
    hasher.update(&NAMESPACE_SEP);
    hasher.update(key);
    hasher.finish()
}

/// Computes the canonical 64-bit XXH3 hash of an already-formatted byte slice with zero allocations.
///
/// The returned hash is guaranteed non-zero (`0` is remapped to `1`).
#[inline]
pub fn hash_bytes(bytes: &[u8]) -> u64 {
    normalize_hash(xxh3_64(bytes))
}
