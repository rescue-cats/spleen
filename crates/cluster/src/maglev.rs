//! Deterministic Maglev Consistent Hash Ring with O(1) lock-free lookup (ADR-0009).
//!
//! Rebuilt off the hot path whenever SWIM membership changes and published atomically via
//! `ArcSwap`. Guarantees ~1/N minimal key churn on any arbitrary node join, leave, or crash
//! (unlike Jump Consistent Hash which remaps ~50% of keys on non-tail node removal).

use crate::config::PeerInfo;
use xxhash_rust::xxh3::xxh3_64_with_seed;

/// Prime lookup table size (`M = 65537`: ~128 KiB LUT fitting in L2 cache, < 0.1% skew).
pub const MAGLEV_TABLE_SIZE: usize = 65_537;

const EMPTY_SLOT: u16 = u16::MAX;

/// Immutable, precomputed Maglev consistent hash lookup table.
#[derive(Debug, Clone)]
pub struct MaglevRing {
    members: Box<[PeerInfo]>,
    lut: Box<[u16]>,
    table_size: usize,
    epoch: u64,
}

impl MaglevRing {
    /// Builds an empty ring (no live members).
    pub fn empty() -> Self {
        Self {
            members: Box::new([]),
            lut: Box::new([]),
            table_size: 0,
            epoch: 0,
        }
    }

    /// Builds a deterministic Maglev lookup table of prime size `MAGLEV_TABLE_SIZE` from `peers`.
    ///
    /// Order-independent: `peers` are sorted canonically by `PeerInfo::id` before permutation.
    pub fn build(peers: Vec<PeerInfo>, epoch: u64) -> Self {
        Self::build_with_table_size(peers, MAGLEV_TABLE_SIZE, epoch)
    }

    /// Builds a Maglev table with an explicit prime `table_size` (primarily for unit tests).
    pub fn build_with_table_size(mut peers: Vec<PeerInfo>, table_size: usize, epoch: u64) -> Self {
        if peers.is_empty() || table_size == 0 {
            return Self {
                members: Box::new([]),
                lut: Box::new([]),
                table_size: 0,
                epoch,
            };
        }

        // Canonical deterministic ordering by NodeId, deduplicating identical IDs.
        peers.sort_by(|a, b| a.id.cmp(&b.id));
        peers.dedup_by(|a, b| a.id == b.id);

        // Cap at u16::MAX - 1 nodes so EMPTY_SLOT remains distinct.
        if peers.len() >= usize::from(EMPTY_SLOT) {
            peers.truncate(usize::from(EMPTY_SLOT) - 1);
        }

        let n = peers.len();
        let m = table_size;
        let m_u64 = m as u64;

        let mut offsets = Vec::with_capacity(n);
        let mut skips = Vec::with_capacity(n);
        for peer in &peers {
            let h1 = xxh3_64_with_seed(peer.id.as_bytes(), 0x1337_CAFE_BABE_0001);
            let h2 = xxh3_64_with_seed(peer.id.as_bytes(), 0xDEAD_BEEF_4242_0002);
            let offset = (h1 % m_u64) as usize;
            let skip = ((h2 % (m_u64 - 1)) + 1) as usize;
            offsets.push(offset);
            skips.push(skip);
        }

        let mut next = vec![0usize; n];
        let mut lut = vec![EMPTY_SLOT; m];
        let mut filled = 0usize;

        while filled < m {
            for i in 0..n {
                let mut pos = (offsets[i] + next[i] * skips[i]) % m;
                while lut[pos] != EMPTY_SLOT {
                    next[i] += 1;
                    pos = (offsets[i] + next[i] * skips[i]) % m;
                }
                lut[pos] = i as u16;
                next[i] += 1;
                filled += 1;
                if filled == m {
                    break;
                }
            }
        }

        Self {
            members: peers.into_boxed_slice(),
            lut: lut.into_boxed_slice(),
            table_size: m,
            epoch,
        }
    }

    /// Lock-free O(1) lookup mapping `key_hash` to its owning cluster member.
    #[inline]
    pub fn owner(&self, key_hash: u64) -> Option<&PeerInfo> {
        if self.table_size == 0 || self.members.is_empty() {
            return None;
        }
        let slot = (key_hash % (self.table_size as u64)) as usize;
        let idx = usize::from(self.lut[slot]);
        self.members.get(idx)
    }

    /// Returns all sorted live members in this ring snapshot.
    #[inline]
    pub fn members(&self) -> &[PeerInfo] {
        &self.members
    }

    /// Returns the number of live members in this ring snapshot.
    #[inline]
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Returns `true` when the ring has zero members.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Monotonic membership ring epoch incremented on every topology rebuild.
    #[inline]
    pub const fn epoch(&self) -> u64 {
        self.epoch
    }
}
