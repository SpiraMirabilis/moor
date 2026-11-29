// Copyright (C) 2026 Ryan Daum <ryan.daum@gmail.com> This program is free
// software: you can redistribute it and/or modify it under the terms of the GNU
// Affero General Public License as published by the Free Software Foundation,
// version 3.
//
// This program is distributed in the hope that it will be useful, but WITHOUT
// ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
// FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more
// details.
//
// You should have received a copy of the GNU Affero General Public License along
// with this program. If not, see <https://www.gnu.org/licenses/>.

//! Lock-free registry of live transaction snapshot versions.
//!
//! Background eviction and tombstone GC must not discard any entry or tombstone
//! whose `commit_version` is newer than the oldest live transaction snapshot.
//! Each transaction claims a thread-affine cache-line-padded atomic slot on
//! startup and releases it via RAII [`ActiveTxGuard`] only after commit,
//! fault-in publication, or rollback finishes.

use moor_common::util::CachePadded;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, AtomicUsize, Ordering, fence},
};

const ACTIVE_TX_SLOTS: usize = 128;
const INACTIVE_VERSION: u64 = u64::MAX;

static NEXT_PREFERRED_SLOT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static PREFERRED_SLOT: usize = NEXT_PREFERRED_SLOT.fetch_add(1, Ordering::Relaxed) & (ACTIVE_TX_SLOTS - 1);
}

/// Lock-free tracker of the minimum pinned `commit_version` across all active transactions.
pub(crate) struct ActiveTxRegistry {
    slots: [CachePadded<AtomicU64>; ACTIVE_TX_SLOTS],
    alloc_bits: [AtomicU64; 2],
    overflow_count: AtomicUsize,
    overflow: Mutex<Vec<Arc<AtomicU64>>>,
}

enum GuardSlot {
    Inline(usize),
    Overflow(Arc<AtomicU64>),
}

/// RAII guard keeping a transaction's conservative `commit_version` pin active until dropped.
pub(crate) struct ActiveTxGuard {
    registry: Arc<ActiveTxRegistry>,
    slot: GuardSlot,
}

impl ActiveTxRegistry {
    pub(crate) fn new() -> Self {
        Self {
            slots: std::array::from_fn(|_| CachePadded::new(AtomicU64::new(INACTIVE_VERSION))),
            alloc_bits: [AtomicU64::new(0), AtomicU64::new(0)],
            overflow_count: AtomicUsize::new(0),
            overflow: Mutex::new(Vec::new()),
        }
    }

    /// Pin `pin_version` for a new transaction.
    ///
    /// Callers must capture `pin_version = snapshot_planes.load_root().commit_version` BEFORE
    /// calling `register`, and acquire the transaction's seed snapshot AFTER `register` returns.
    /// Because `register` issues a `SeqCst` fence after storing `pin_version`, the evictor's
    /// `SeqCst` fence before scanning guarantees `oldest_live_commit_version <= snapshot.commit_version`.
    pub(crate) fn register(self: &Arc<Self>, pin_version: u64) -> ActiveTxGuard {
        let preferred = PREFERRED_SLOT.with(|slot| *slot);
        let slot = if let Some(idx) = self.try_claim_slot(preferred) {
            self.slots[idx].store(pin_version, Ordering::Release);
            GuardSlot::Inline(idx)
        } else if let Some(idx) = self.claim_any_slot(preferred) {
            self.slots[idx].store(pin_version, Ordering::Release);
            GuardSlot::Inline(idx)
        } else {
            let entry = Arc::new(AtomicU64::new(pin_version));
            {
                let mut overflow = self.overflow.lock().expect("active_tx overflow lock");
                overflow.push(Arc::clone(&entry));
                self.overflow_count.store(overflow.len(), Ordering::Release);
            }
            GuardSlot::Overflow(entry)
        };

        // Pair with the SeqCst fence in `oldest_live_commit_version`.
        fence(Ordering::SeqCst);

        ActiveTxGuard {
            registry: Arc::clone(self),
            slot,
        }
    }

    /// Return the minimum `commit_version` pinned by any active transaction, capped at
    /// `current_commit_version`.
    pub(crate) fn oldest_live_commit_version(&self, current_commit_version: u64) -> u64 {
        // Pair with the SeqCst fence in `register`.
        fence(Ordering::SeqCst);

        let mut oldest = current_commit_version;
        for slot in &self.slots {
            let v = slot.load(Ordering::Acquire);
            if v < oldest {
                oldest = v;
            }
        }

        if self.overflow_count.load(Ordering::Acquire) > 0 {
            let overflow = self.overflow.lock().expect("active_tx overflow lock");
            for slot in overflow.iter() {
                let v = slot.load(Ordering::Acquire);
                if v < oldest {
                    oldest = v;
                }
            }
        }

        oldest
    }

    #[inline]
    fn try_claim_slot(&self, idx: usize) -> Option<usize> {
        let word = idx >> 6;
        let bit = 1_u64 << (idx & 63);
        let prev = self.alloc_bits[word].fetch_or(bit, Ordering::Acquire);
        if (prev & bit) == 0 { Some(idx) } else { None }
    }

    fn claim_any_slot(&self, preferred: usize) -> Option<usize> {
        let first_word = preferred >> 6;
        for offset in 0..2 {
            let word = (first_word + offset) & 1;
            let mut bits = self.alloc_bits[word].load(Ordering::Relaxed);
            while bits != u64::MAX {
                let bit_idx = (!bits).trailing_zeros() as usize;
                let mask = 1_u64 << bit_idx;
                match self.alloc_bits[word].compare_exchange_weak(
                    bits,
                    bits | mask,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return Some((word << 6) | bit_idx),
                    Err(actual) => bits = actual,
                }
            }
        }
        None
    }
}

impl Drop for ActiveTxGuard {
    fn drop(&mut self) {
        match &self.slot {
            GuardSlot::Inline(idx) => {
                let idx = *idx;
                self.registry.slots[idx].store(INACTIVE_VERSION, Ordering::Release);
                let word = idx >> 6;
                let bit = 1_u64 << (idx & 63);
                self.registry.alloc_bits[word].fetch_and(!bit, Ordering::Release);
            }
            GuardSlot::Overflow(entry) => {
                entry.store(INACTIVE_VERSION, Ordering::Release);
                let mut overflow = self
                    .registry
                    .overflow
                    .lock()
                    .expect("active_tx overflow lock");
                if let Some(pos) = overflow.iter().position(|e| Arc::ptr_eq(e, entry)) {
                    overflow.swap_remove(pos);
                }
                self.registry
                    .overflow_count
                    .store(overflow.len(), Ordering::Release);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_tx_tracks_oldest_and_releases_on_drop() {
        let registry = Arc::new(ActiveTxRegistry::new());
        assert_eq!(registry.oldest_live_commit_version(10), 10);

        let g1 = registry.register(5);
        assert_eq!(registry.oldest_live_commit_version(10), 5);

        let g2 = registry.register(8);
        assert_eq!(registry.oldest_live_commit_version(10), 5);

        drop(g1);
        assert_eq!(registry.oldest_live_commit_version(10), 8);

        drop(g2);
        assert_eq!(registry.oldest_live_commit_version(10), 10);
    }

    #[test]
    fn active_tx_handles_more_than_128_concurrent_guards() {
        let registry = Arc::new(ActiveTxRegistry::new());
        let mut guards = Vec::new();
        for v in 1..=160_u64 {
            guards.push(registry.register(v));
        }
        assert_eq!(registry.oldest_live_commit_version(200), 1);
        assert!(registry.overflow_count.load(Ordering::Acquire) >= 32);

        // Drop the first 100 guards; oldest should advance to 101 (inline) and then into overflow.
        guards.drain(0..100);
        assert_eq!(registry.oldest_live_commit_version(200), 101);

        guards.drain(0..40);
        assert_eq!(registry.oldest_live_commit_version(200), 141);

        guards.clear();
        assert_eq!(registry.overflow_count.load(Ordering::Acquire), 0);
        assert_eq!(registry.oldest_live_commit_version(200), 200);
    }
}
