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

//! Per-object recency tracking for paged relation eviction.
//!
//! Uses a lock-free `papaya::HashMap<Obj, AtomicU32>` packing:
//! - Bits `0..31`: `last_used_sec` (seconds since `MoorDB` open; wraps after ~68 years).
//! - Bit `31`: second-chance `REF_BIT` (`0x8000_0000`).
//!
//! Hot-path touches skip the atomic store whenever `current == (now_sec | REF_BIT)`,
//! bounding write sharing on hot objects like `#0` to at most one store per second.

use moor_common::util::Instant;
use moor_var::Obj;
use std::sync::atomic::{AtomicU32, Ordering};

const REF_BIT: u32 = 1_u32 << 31;
const TIME_MASK: u32 = !REF_BIT;

/// Concurrent per-object recency and second-chance reference table.
pub(crate) struct RecencyTable {
    epoch: Instant,
    map: papaya::HashMap<Obj, AtomicU32>,
}

impl RecencyTable {
    pub(crate) fn new() -> Self {
        Self {
            epoch: Instant::now(),
            map: papaya::HashMap::new(),
        }
    }

    /// Current elapsed seconds since `MoorDB` open, masked to 31 bits.
    #[inline]
    pub(crate) fn now_sec(&self) -> u32 {
        (self.epoch.elapsed().as_secs() as u32) & TIME_MASK
    }

    /// Record an access to `obj`. Performs no atomic write if `obj` was already touched in the
    /// current second with `REF_BIT` set.
    #[inline]
    pub(crate) fn touch(&self, obj: Obj) {
        let desired = self.now_sec() | REF_BIT;
        let guard = self.map.pin();
        if let Some(slot) = guard.get(&obj) {
            if slot.load(Ordering::Relaxed) != desired {
                slot.store(desired, Ordering::Relaxed);
            }
            return;
        }
        guard.get_or_insert_with(obj, || AtomicU32::new(desired));
    }

    /// Second-chance clock test: if `REF_BIT` is set for `obj`, clear it and return `true`
    /// (giving the object a second chance). Returns `false` when the object is cold and eligible
    /// for eviction.
    #[inline]
    pub(crate) fn check_and_clear_ref(&self, obj: &Obj) -> bool {
        let guard = self.map.pin();
        let Some(slot) = guard.get(obj) else {
            return false;
        };
        let prev = slot.load(Ordering::Relaxed);
        if (prev & REF_BIT) != 0 {
            slot.fetch_and(TIME_MASK, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Elapsed seconds since `obj` was last touched relative to `now_sec`.
    #[inline]
    pub(crate) fn idle_seconds(&self, obj: &Obj, now_sec: u32) -> u64 {
        let guard = self.map.pin();
        let Some(slot) = guard.get(obj) else {
            return u64::from(now_sec);
        };
        let last = slot.load(Ordering::Relaxed) & TIME_MASK;
        u64::from(now_sec.saturating_sub(last))
    }

    /// Remove recency state for a recycled object.
    #[allow(dead_code)]
    pub(crate) fn remove(&self, obj: &Obj) {
        let guard = self.map.pin();
        guard.remove(obj);
    }

    /// Test helper: force `obj`'s last-used timestamp to `sec` with `REF_BIT` cleared.
    #[cfg(test)]
    pub(crate) fn set_cold_at(&self, obj: Obj, sec: u32) {
        let val = sec & TIME_MASK;
        let guard = self.map.pin();
        if let Some(slot) = guard.get(&obj) {
            slot.store(val, Ordering::Relaxed);
        } else {
            guard.insert(obj, AtomicU32::new(val));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recency_second_chance_clears_ref_bit_then_reports_cold() {
        let table = RecencyTable::new();
        let obj = Obj::mk_id(42);
        assert!(!table.check_and_clear_ref(&obj));

        table.touch(obj);
        assert!(table.check_and_clear_ref(&obj));
        assert!(!table.check_and_clear_ref(&obj));
    }

    #[test]
    fn recency_tracks_idle_seconds() {
        let table = RecencyTable::new();
        let obj = Obj::mk_id(7);
        table.set_cold_at(obj, 10);
        assert_eq!(table.idle_seconds(&obj, 25), 15);
        assert_eq!(table.idle_seconds(&Obj::mk_id(99), 25), 25);
    }
}
