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

use crate::Timestamp;
use crate::tx::{RelationCodomain, RelationCodomainHashable, RelationDomain};
use ahash::AHasher;
use imbl::shared_ptr::DefaultSharedPtr;
use std::{collections::HashMap, hash::BuildHasherDefault};

/// Type alias for imbl HashMap with AHasher
type ImblHashMap<K, V> = imbl::GenericHashMap<K, V, BuildHasherDefault<AHasher>, DefaultSharedPtr>;

/// Type alias for imbl HashSet with AHasher
type ImblHashSet<T> = imbl::GenericHashSet<T, BuildHasherDefault<AHasher>, DefaultSharedPtr>;

#[derive(Debug, Clone, PartialEq)]
pub struct Entry<T: Clone + PartialEq> {
    pub ts: Timestamp,
    pub value: T,
}

/// Three-state lookup result for relation indexes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum IndexLookup<'a, T: Clone + PartialEq> {
    /// Entry is present in memory at this snapshot.
    Present {
        entry: &'a Entry<T>,
        commit_version: u64,
    },
    /// Key was deleted at `commit_version` and is known absent at this snapshot.
    Tombstone { ts: Timestamp, commit_version: u64 },
    /// Key is not loaded in memory (evicted, never loaded, or absent if fully loaded).
    NotLoaded,
}

/// Metadata summary for an entry stored in a `PagedRelationIndex`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PagedEntryMeta {
    Present {
        commit_version: u64,
        approx_bytes: usize,
    },
    Tombstone {
        commit_version: u64,
    },
}

/// Trait for different indexing strategies for relation caches
pub trait RelationIndex<Domain, Codomain>: Send + Sync
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    fn insert_entry(
        &mut self,
        ts: Timestamp,
        domain: Domain,
        codomain: Codomain,
    ) -> Option<Entry<Codomain>>;
    fn insert_tombstone(&mut self, _ts: Timestamp, domain: Domain) -> Option<Entry<Codomain>>;
    fn index_lookup(&self, domain: &Domain) -> Option<&Entry<Codomain>>;
    fn lookup_state(&self, domain: &Domain) -> IndexLookup<'_, Codomain> {
        match self.index_lookup(domain) {
            Some(entry) => IndexLookup::Present {
                entry,
                commit_version: 0,
            },
            None => IndexLookup::NotLoaded,
        }
    }
    fn remove_entry(&mut self, domain: &Domain) -> Option<Entry<Codomain>>;
    fn iter(&self) -> Box<dyn Iterator<Item = (&Domain, &Entry<Codomain>)> + '_>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn apply_batch(
        &mut self,
        inserts: Vec<(Timestamp, Domain, Codomain)>,
        tombstones: Vec<(Timestamp, Domain)>,
    ) {
        for (ts, domain, codomain) in inserts {
            self.insert_entry(ts, domain, codomain);
        }
        for (ts, domain) in tombstones {
            self.insert_tombstone(ts, domain);
        }
    }
    fn apply_batch_versioned(
        &mut self,
        _commit_version: u64,
        inserts: Vec<(Timestamp, Domain, Codomain)>,
        tombstones: Vec<(Timestamp, Domain)>,
    ) {
        self.apply_batch(inserts, tombstones);
    }
    /// Insert a faulted-in entry if `domain` is currently `NotLoaded` (`commit_version = 0`).
    /// Never overwrites an existing `Present` or `Tombstone` entry.
    fn insert_fault_in(&mut self, _ts: Timestamp, _domain: Domain, _codomain: Codomain) -> bool {
        false
    }
    /// Whether this index uses three-state paged storage (`Present` / `Tombstone` / `NotLoaded`).
    fn is_paged(&self) -> bool {
        false
    }
    /// Approximate heap bytes currently held by `Present` entries in a paged index.
    fn total_bytes(&self) -> usize {
        0
    }
    /// Number of active tombstones currently retained in a paged index.
    fn tombstone_count(&self) -> usize {
        0
    }
    /// Evict `domain` if it is `Present` with `commit_version == expected_commit_version`.
    /// Returns the evicted entry's `approx_bytes` on success.
    fn evict_if_version(
        &mut self,
        _domain: &Domain,
        _expected_commit_version: u64,
    ) -> Option<usize> {
        None
    }
    /// Remove a `Tombstone` for `domain` if its `commit_version == expected_commit_version`.
    fn gc_tombstone_if_version(&mut self, _domain: &Domain, _expected_commit_version: u64) -> bool {
        false
    }
    /// Iterate over metadata of all `Present` and `Tombstone` entries in a paged index.
    fn iter_paged_meta(&self) -> Box<dyn Iterator<Item = (&Domain, PagedEntryMeta)> + '_> {
        Box::new(std::iter::empty())
    }
    /// Enable or disable tombstone retention for deletions on paged indexes.
    fn set_track_tombstones(&mut self, _track: bool) {}
    /// Whether deletions on this index record tombstones.
    fn tracks_tombstones(&self) -> bool {
        false
    }
    fn fork(&self) -> Box<dyn RelationIndex<Domain, Codomain>>;

    /// Get all domains that map to the given codomain
    /// Returns empty Vec if no secondary index is supported
    fn get_by_codomain(&self, _codomain: &Codomain) -> Vec<Domain> {
        Vec::new()
    }

    /// Visit each domain that maps to the given codomain.
    /// Default implementation delegates to `get_by_codomain`.
    fn for_each_by_codomain(&self, codomain: &Codomain, f: &mut dyn FnMut(&Domain)) {
        for domain in self.get_by_codomain(codomain) {
            f(&domain);
        }
    }

    /// Whether this index supports secondary lookups
    fn has_secondary_index(&self) -> bool {
        false
    }

    /// Whether the provider has been fully loaded into this index
    fn is_provider_fully_loaded(&self) -> bool {
        false
    }

    /// Mark the provider as fully loaded
    fn set_provider_fully_loaded(&mut self, loaded: bool);
}

/// Hash-based implementation of RelationIndex using imbl::HashMap
#[derive(Clone)]
pub struct HashRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    /// Internal index of the cache.
    pub entries: ImblHashMap<Domain, Entry<Codomain>>,

    /// Optional secondary index: Codomain -> Set<Domain>
    /// Only present if secondary indexing is enabled
    secondary_index: Option<ImblHashMap<Codomain, ImblHashSet<Domain>>>,

    /// Whether the provider has been fully loaded
    provider_fully_loaded: bool,
}

// Basic constructor for any Domain that supports Hash
impl<Domain, Codomain> HashRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    pub fn new() -> Self {
        Self {
            entries: Default::default(),
            secondary_index: None,
            provider_fully_loaded: false,
        }
    }
}

// Secondary index constructor - requires Codomain to also support Hash+Eq
impl<Domain, Codomain> HashRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomainHashable,
{
    pub fn new_with_secondary() -> Self {
        Self {
            entries: Default::default(),
            secondary_index: Some(Default::default()),
            provider_fully_loaded: false,
        }
    }
}

// Basic implementation for all types
impl<Domain, Codomain> RelationIndex<Domain, Codomain> for HashRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    fn insert_entry(
        &mut self,
        ts: Timestamp,
        domain: Domain,
        codomain: Codomain,
    ) -> Option<Entry<Codomain>> {
        // Update primary index using owned values from caller.
        self.entries.insert(
            domain,
            Entry {
                ts,
                value: codomain,
            },
        )
    }

    fn insert_tombstone(&mut self, _ts: Timestamp, domain: Domain) -> Option<Entry<Codomain>> {
        self.entries.remove(&domain)
    }

    fn index_lookup(&self, domain: &Domain) -> Option<&Entry<Codomain>> {
        self.entries.get(domain)
    }

    fn remove_entry(&mut self, domain: &Domain) -> Option<Entry<Codomain>> {
        self.entries.remove(domain)
    }

    fn iter(&self) -> Box<dyn Iterator<Item = (&Domain, &Entry<Codomain>)> + '_> {
        Box::new(self.entries.iter())
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn apply_batch(
        &mut self,
        inserts: Vec<(Timestamp, Domain, Codomain)>,
        tombstones: Vec<(Timestamp, Domain)>,
    ) {
        for (ts, domain, codomain) in inserts {
            self.insert_entry(ts, domain, codomain);
        }
        for (ts, domain) in tombstones {
            self.insert_tombstone(ts, domain);
        }
    }

    fn fork(&self) -> Box<dyn RelationIndex<Domain, Codomain>> {
        Box::new(self.clone())
    }

    fn get_by_codomain(&self, _codomain: &Codomain) -> Vec<Domain> {
        // This will only work if created with new_with_secondary()
        // and both Domain and Codomain implement Hash+Eq
        Vec::new()
    }

    fn has_secondary_index(&self) -> bool {
        self.secondary_index.is_some()
    }

    fn is_provider_fully_loaded(&self) -> bool {
        self.provider_fully_loaded
    }

    fn set_provider_fully_loaded(&mut self, loaded: bool) {
        self.provider_fully_loaded = loaded;
    }
}

/// Wrapper that adds proper secondary index support to HashRelationIndex
pub struct SecondaryIndexRelation<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomainHashable,
{
    inner: HashRelationIndex<Domain, Codomain>,
}

impl<Domain, Codomain> SecondaryIndexRelation<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomainHashable,
{
    pub fn new() -> Self {
        Self {
            inner: HashRelationIndex::new_with_secondary(),
        }
    }

    fn remove_from_secondary(&mut self, codomain: &Codomain, domain: &Domain) {
        if let Some(ref mut secondary) = self.inner.secondary_index
            && let Some(mut domain_set) = secondary.remove(codomain)
        {
            domain_set.remove(domain);
            // Only reinsert if set is not empty - this prevents memory leaks
            if !domain_set.is_empty() {
                secondary.insert(codomain.clone(), domain_set);
            }
            // If empty, we just let it get dropped - automatic cleanup
        }
    }

    fn add_to_secondary_owned(&mut self, codomain: Codomain, domain: Domain) {
        if let Some(ref mut secondary) = self.inner.secondary_index {
            secondary
                .entry(codomain)
                .or_insert_with(Default::default)
                .insert(domain);
        }
    }
}

impl<Domain, Codomain> RelationIndex<Domain, Codomain> for SecondaryIndexRelation<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomainHashable,
{
    fn insert_entry(
        &mut self,
        ts: Timestamp,
        domain: Domain,
        codomain: Codomain,
    ) -> Option<Entry<Codomain>> {
        let result = self
            .inner
            .insert_entry(ts, domain.clone(), codomain.clone());

        if let Some(ref old) = result {
            self.remove_from_secondary(&old.value, &domain);
        }
        self.add_to_secondary_owned(codomain, domain);

        result
    }

    fn insert_tombstone(&mut self, ts: Timestamp, domain: Domain) -> Option<Entry<Codomain>> {
        let result = self.inner.insert_tombstone(ts, domain.clone());

        if let Some(ref old) = result {
            self.remove_from_secondary(&old.value, &domain);
        }

        result
    }

    fn index_lookup(&self, domain: &Domain) -> Option<&Entry<Codomain>> {
        self.inner.entries.get(domain)
    }

    fn remove_entry(&mut self, domain: &Domain) -> Option<Entry<Codomain>> {
        let old_entry = self.inner.entries.remove(domain);

        // Clean up secondary index
        if let Some(ref old) = old_entry {
            self.remove_from_secondary(&old.value, domain);
        }

        old_entry
    }

    fn iter(&self) -> Box<dyn Iterator<Item = (&Domain, &Entry<Codomain>)> + '_> {
        Box::new(self.inner.entries.iter())
    }

    fn len(&self) -> usize {
        self.inner.entries.len()
    }

    fn apply_batch(
        &mut self,
        inserts: Vec<(Timestamp, Domain, Codomain)>,
        tombstones: Vec<(Timestamp, Domain)>,
    ) {
        type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<AHasher>>;

        // Group net secondary-index changes by codomain to reduce repeated map churn.
        let mut removals: FastMap<Codomain, Vec<Domain>> =
            FastMap::with_hasher(BuildHasherDefault::<AHasher>::default());
        let mut additions: FastMap<Codomain, Vec<Domain>> =
            FastMap::with_hasher(BuildHasherDefault::<AHasher>::default());

        for (ts, domain, codomain) in inserts {
            let old = self
                .inner
                .insert_entry(ts, domain.clone(), codomain.clone());
            let changed_codomain = match old {
                Some(old) => {
                    if old.value != codomain {
                        removals.entry(old.value).or_default().push(domain.clone());
                        true
                    } else {
                        false
                    }
                }
                None => true,
            };

            // Insert/update to same codomain needs no secondary change.
            if changed_codomain {
                additions.entry(codomain).or_default().push(domain);
            }
        }
        for (ts, domain) in tombstones {
            if let Some(old) = self.inner.insert_tombstone(ts, domain.clone()) {
                removals.entry(old.value).or_default().push(domain);
            }
        }

        if let Some(ref mut secondary) = self.inner.secondary_index {
            for (codomain, domains) in removals {
                if let Some(mut set) = secondary.remove(&codomain) {
                    for domain in domains {
                        set.remove(&domain);
                    }
                    if !set.is_empty() {
                        secondary.insert(codomain, set);
                    }
                }
            }
            for (codomain, domains) in additions {
                let mut set = secondary.remove(&codomain).unwrap_or_default();
                for domain in domains {
                    set.insert(domain);
                }
                secondary.insert(codomain, set);
            }
        }
    }

    fn fork(&self) -> Box<dyn RelationIndex<Domain, Codomain>> {
        Box::new(Self {
            inner: self.inner.clone(),
        })
    }

    fn get_by_codomain(&self, codomain: &Codomain) -> Vec<Domain> {
        if let Some(ref secondary) = self.inner.secondary_index {
            secondary
                .get(codomain)
                .map(|set| set.iter().cloned().collect())
                .unwrap_or_default()
        } else {
            Vec::new()
        }
    }

    fn for_each_by_codomain(&self, codomain: &Codomain, f: &mut dyn FnMut(&Domain)) {
        if let Some(ref secondary) = self.inner.secondary_index
            && let Some(set) = secondary.get(codomain)
        {
            for domain in set.iter() {
                f(domain);
            }
        }
    }

    fn has_secondary_index(&self) -> bool {
        true
    }

    fn is_provider_fully_loaded(&self) -> bool {
        self.inner.provider_fully_loaded
    }

    fn set_provider_fully_loaded(&mut self, loaded: bool) {
        self.inner.provider_fully_loaded = loaded;
    }
}

/// Entry stored inside a `PagedRelationIndex`.
#[derive(Debug, Clone, PartialEq)]
enum PagedEntry<T: Clone + PartialEq> {
    Present {
        entry: Entry<T>,
        commit_version: u64,
        approx_bytes: usize,
    },
    Tombstone {
        ts: Timestamp,
        commit_version: u64,
    },
}

/// Three-state persistent hash index (`Present` / `Tombstone` / `NotLoaded`) for pageable
/// relations (`object_propvalues` and `object_verbs`).
///
/// Tracks `total_bytes` and `tombstone_count` incrementally in O(1) so eviction and tombstone GC
/// never need to re-measure entry sizes.
#[derive(Clone)]
pub struct PagedRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    entries: ImblHashMap<Domain, PagedEntry<Codomain>>,
    total_bytes: usize,
    tombstone_count: usize,
    provider_fully_loaded: bool,
    track_tombstones: bool,
    size_fn: fn(&Domain, &Codomain) -> usize,
}

impl<Domain, Codomain> PagedRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    pub fn new(size_fn: fn(&Domain, &Codomain) -> usize) -> Self {
        Self {
            entries: Default::default(),
            total_bytes: 0,
            tombstone_count: 0,
            provider_fully_loaded: false,
            track_tombstones: false,
            size_fn,
        }
    }

    fn insert_entry_inner(
        &mut self,
        ts: Timestamp,
        commit_version: u64,
        domain: Domain,
        codomain: Codomain,
    ) -> Option<Entry<Codomain>> {
        let approx_bytes = (self.size_fn)(&domain, &codomain);
        let new_entry = PagedEntry::Present {
            entry: Entry {
                ts,
                value: codomain,
            },
            commit_version,
            approx_bytes,
        };
        let old = self.entries.insert(domain, new_entry);
        self.total_bytes = self.total_bytes.saturating_add(approx_bytes);
        match old {
            Some(PagedEntry::Present {
                entry,
                approx_bytes: old_bytes,
                ..
            }) => {
                self.total_bytes = self.total_bytes.saturating_sub(old_bytes);
                Some(entry)
            }
            Some(PagedEntry::Tombstone { .. }) => {
                self.tombstone_count = self.tombstone_count.saturating_sub(1);
                None
            }
            None => None,
        }
    }

    fn insert_tombstone_inner(
        &mut self,
        ts: Timestamp,
        commit_version: u64,
        domain: Domain,
    ) -> Option<Entry<Codomain>> {
        let keep_tombstone = !self.provider_fully_loaded || self.track_tombstones;
        let old = if keep_tombstone {
            self.entries
                .insert(domain, PagedEntry::Tombstone { ts, commit_version })
        } else {
            self.entries.remove(&domain)
        };
        match old {
            Some(PagedEntry::Present {
                entry,
                approx_bytes,
                ..
            }) => {
                self.total_bytes = self.total_bytes.saturating_sub(approx_bytes);
                if keep_tombstone {
                    self.tombstone_count += 1;
                }
                Some(entry)
            }
            Some(PagedEntry::Tombstone { .. }) => {
                if !keep_tombstone {
                    self.tombstone_count = self.tombstone_count.saturating_sub(1);
                }
                None
            }
            None => {
                if keep_tombstone {
                    self.tombstone_count += 1;
                }
                None
            }
        }
    }
}

impl<Domain, Codomain> RelationIndex<Domain, Codomain> for PagedRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    fn insert_entry(
        &mut self,
        ts: Timestamp,
        domain: Domain,
        codomain: Codomain,
    ) -> Option<Entry<Codomain>> {
        self.insert_entry_inner(ts, 0, domain, codomain)
    }

    fn insert_tombstone(&mut self, ts: Timestamp, domain: Domain) -> Option<Entry<Codomain>> {
        self.insert_tombstone_inner(ts, 0, domain)
    }

    fn index_lookup(&self, domain: &Domain) -> Option<&Entry<Codomain>> {
        match self.entries.get(domain) {
            Some(PagedEntry::Present { entry, .. }) => Some(entry),
            Some(PagedEntry::Tombstone { .. }) | None => None,
        }
    }

    fn lookup_state(&self, domain: &Domain) -> IndexLookup<'_, Codomain> {
        match self.entries.get(domain) {
            Some(PagedEntry::Present {
                entry,
                commit_version,
                ..
            }) => IndexLookup::Present {
                entry,
                commit_version: *commit_version,
            },
            Some(PagedEntry::Tombstone { ts, commit_version }) => IndexLookup::Tombstone {
                ts: *ts,
                commit_version: *commit_version,
            },
            None => IndexLookup::NotLoaded,
        }
    }

    fn remove_entry(&mut self, domain: &Domain) -> Option<Entry<Codomain>> {
        match self.entries.remove(domain) {
            Some(PagedEntry::Present {
                entry,
                approx_bytes,
                ..
            }) => {
                self.total_bytes = self.total_bytes.saturating_sub(approx_bytes);
                Some(entry)
            }
            Some(PagedEntry::Tombstone { .. }) => {
                self.tombstone_count = self.tombstone_count.saturating_sub(1);
                None
            }
            None => None,
        }
    }

    fn iter(&self) -> Box<dyn Iterator<Item = (&Domain, &Entry<Codomain>)> + '_> {
        Box::new(self.entries.iter().filter_map(|(k, v)| match v {
            PagedEntry::Present { entry, .. } => Some((k, entry)),
            PagedEntry::Tombstone { .. } => None,
        }))
    }

    fn len(&self) -> usize {
        self.entries.len().saturating_sub(self.tombstone_count)
    }

    fn apply_batch(
        &mut self,
        inserts: Vec<(Timestamp, Domain, Codomain)>,
        tombstones: Vec<(Timestamp, Domain)>,
    ) {
        self.apply_batch_versioned(0, inserts, tombstones);
    }

    fn apply_batch_versioned(
        &mut self,
        commit_version: u64,
        inserts: Vec<(Timestamp, Domain, Codomain)>,
        tombstones: Vec<(Timestamp, Domain)>,
    ) {
        for (ts, domain, codomain) in inserts {
            self.insert_entry_inner(ts, commit_version, domain, codomain);
        }
        for (ts, domain) in tombstones {
            self.insert_tombstone_inner(ts, commit_version, domain);
        }
    }

    fn insert_fault_in(&mut self, ts: Timestamp, domain: Domain, codomain: Codomain) -> bool {
        if self.entries.contains_key(&domain) {
            return false;
        }
        let approx_bytes = (self.size_fn)(&domain, &codomain);
        self.entries.insert(
            domain,
            PagedEntry::Present {
                entry: Entry {
                    ts,
                    value: codomain,
                },
                commit_version: 0,
                approx_bytes,
            },
        );
        self.total_bytes = self.total_bytes.saturating_add(approx_bytes);
        true
    }

    fn is_paged(&self) -> bool {
        true
    }

    fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    fn tombstone_count(&self) -> usize {
        self.tombstone_count
    }

    fn evict_if_version(&mut self, domain: &Domain, expected_commit_version: u64) -> Option<usize> {
        let approx_bytes = match self.entries.get(domain) {
            Some(PagedEntry::Present {
                commit_version,
                approx_bytes,
                ..
            }) if *commit_version == expected_commit_version => *approx_bytes,
            _ => return None,
        };
        self.entries.remove(domain);
        self.total_bytes = self.total_bytes.saturating_sub(approx_bytes);
        self.provider_fully_loaded = false;
        self.track_tombstones = true;
        Some(approx_bytes)
    }

    fn gc_tombstone_if_version(&mut self, domain: &Domain, expected_commit_version: u64) -> bool {
        let matches = matches!(
            self.entries.get(domain),
            Some(PagedEntry::Tombstone { commit_version, .. })
                if *commit_version == expected_commit_version
        );
        if !matches {
            return false;
        }
        self.entries.remove(domain);
        self.tombstone_count = self.tombstone_count.saturating_sub(1);
        true
    }

    fn iter_paged_meta(&self) -> Box<dyn Iterator<Item = (&Domain, PagedEntryMeta)> + '_> {
        Box::new(self.entries.iter().map(|(k, v)| {
            let meta = match v {
                PagedEntry::Present {
                    commit_version,
                    approx_bytes,
                    ..
                } => PagedEntryMeta::Present {
                    commit_version: *commit_version,
                    approx_bytes: *approx_bytes,
                },
                PagedEntry::Tombstone { commit_version, .. } => PagedEntryMeta::Tombstone {
                    commit_version: *commit_version,
                },
            };
            (k, meta)
        }))
    }

    fn set_track_tombstones(&mut self, track: bool) {
        self.track_tombstones = track;
    }

    fn tracks_tombstones(&self) -> bool {
        self.track_tombstones
    }

    fn fork(&self) -> Box<dyn RelationIndex<Domain, Codomain>> {
        Box::new(self.clone())
    }

    fn is_provider_fully_loaded(&self) -> bool {
        self.provider_fully_loaded
    }

    fn set_provider_fully_loaded(&mut self, loaded: bool) {
        self.provider_fully_loaded = loaded;
        if !loaded {
            self.track_tombstones = true;
        }
    }
}

/// Read-only overlay combining a snapshot base index with entries faulted in during a transaction.
///
/// Used as `WorkingSet.base_index` when a transaction reads a paged property from storage and then
/// mutates it (for example, appending to a faulted-in list property) so 3-way conflict resolution
/// and list-append classification observe the faulted-in base value without cloning the root map.
pub(crate) struct OverlayRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    base: std::sync::Arc<dyn RelationIndex<Domain, Codomain>>,
    overlay: ahash::AHashMap<Domain, Entry<Codomain>>,
}

impl<Domain, Codomain> OverlayRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    pub(crate) fn new(
        base: std::sync::Arc<dyn RelationIndex<Domain, Codomain>>,
        overlay: ahash::AHashMap<Domain, Entry<Codomain>>,
    ) -> Self {
        Self { base, overlay }
    }
}

impl<Domain, Codomain> RelationIndex<Domain, Codomain> for OverlayRelationIndex<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    fn insert_entry(
        &mut self,
        ts: Timestamp,
        domain: Domain,
        codomain: Codomain,
    ) -> Option<Entry<Codomain>> {
        self.overlay.insert(
            domain,
            Entry {
                ts,
                value: codomain,
            },
        )
    }

    fn insert_tombstone(&mut self, _ts: Timestamp, domain: Domain) -> Option<Entry<Codomain>> {
        self.overlay.remove(&domain)
    }

    fn index_lookup(&self, domain: &Domain) -> Option<&Entry<Codomain>> {
        self.overlay
            .get(domain)
            .or_else(|| self.base.index_lookup(domain))
    }

    fn lookup_state(&self, domain: &Domain) -> IndexLookup<'_, Codomain> {
        if let Some(entry) = self.overlay.get(domain) {
            IndexLookup::Present {
                entry,
                commit_version: 0,
            }
        } else {
            self.base.lookup_state(domain)
        }
    }

    fn remove_entry(&mut self, domain: &Domain) -> Option<Entry<Codomain>> {
        self.overlay.remove(domain)
    }

    fn iter(&self) -> Box<dyn Iterator<Item = (&Domain, &Entry<Codomain>)> + '_> {
        let base_only = self
            .base
            .iter()
            .filter(|(domain, _)| !self.overlay.contains_key(*domain));
        Box::new(self.overlay.iter().chain(base_only))
    }

    fn len(&self) -> usize {
        self.base.len()
            + self
                .overlay
                .keys()
                .filter(|k| self.base.index_lookup(k).is_none())
                .count()
    }

    fn fork(&self) -> Box<dyn RelationIndex<Domain, Codomain>> {
        Box::new(Self {
            base: std::sync::Arc::clone(&self.base),
            overlay: self.overlay.clone(),
        })
    }

    fn is_provider_fully_loaded(&self) -> bool {
        self.base.is_provider_fully_loaded()
    }

    fn set_provider_fully_loaded(&mut self, _loaded: bool) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::relation_key_unchanged;

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct TestDomain(u64);
    impl crate::tx::KeyTarget for TestDomain {}

    impl std::fmt::Display for TestDomain {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.0)
        }
    }

    #[derive(Clone, PartialEq, Eq, Hash, Debug)]
    struct TestCodomain(u64);
    impl RelationCodomain for TestCodomain {}

    fn fully_loaded_index() -> HashRelationIndex<TestDomain, TestCodomain> {
        let mut index = HashRelationIndex::new();
        index.set_provider_fully_loaded(true);
        index
    }

    #[test]
    fn exact_rebase_key_check_uses_timestamp_and_existence() {
        let key = TestDomain(1);
        let unrelated = TestDomain(2);
        let value = TestCodomain(100);

        let mut checked = fully_loaded_index();
        checked.insert_entry(Timestamp(10), key.clone(), value.clone());

        let mut winner = checked.clone();
        winner.insert_entry(Timestamp(11), unrelated, TestCodomain(200));
        assert!(relation_key_unchanged(&checked, &winner, &key, 1));

        winner.insert_entry(Timestamp(12), key.clone(), value);
        assert!(!relation_key_unchanged(&checked, &winner, &key, 1));

        let missing = TestDomain(3);
        assert!(relation_key_unchanged(&checked, &winner, &missing, 1));
        winner.insert_entry(Timestamp(13), missing.clone(), TestCodomain(300));
        assert!(!relation_key_unchanged(&checked, &winner, &missing, 1));
    }

    #[test]
    fn exact_rebase_key_check_requires_authoritative_indexes() {
        let key = TestDomain(1);
        let checked = HashRelationIndex::<TestDomain, TestCodomain>::new();
        let winner = fully_loaded_index();

        assert!(!relation_key_unchanged(&checked, &winner, &key, 1));
    }

    #[test]
    fn paged_rebase_key_check_allows_fault_in_eviction_and_tombstone_gc() {
        let k = TestDomain(1);
        let mut checked = PagedRelationIndex::<TestDomain, TestCodomain>::new(|_, _| 8);
        checked.set_provider_fully_loaded(false);
        let mut winner = checked.clone();

        // (NotLoaded, NotLoaded) -> unchanged
        assert!(relation_key_unchanged(&checked, &winner, &k, 5));

        // Intervening fault-in (commit_version = 0 <= 5) -> unchanged
        winner.insert_fault_in(Timestamp(2), k.clone(), TestCodomain(10));
        assert!(relation_key_unchanged(&checked, &winner, &k, 5));

        // Real concurrent write (commit_version = 6 > 5) -> changed
        winner.apply_batch_versioned(
            6,
            vec![(Timestamp(10), k.clone(), TestCodomain(20))],
            vec![],
        );
        assert!(!relation_key_unchanged(&checked, &winner, &k, 5));

        // Intervening eviction of entry written at commit_version 4 <= 5 -> unchanged
        checked.apply_batch_versioned(4, vec![(Timestamp(8), k.clone(), TestCodomain(15))], vec![]);
        let mut evicted_winner = checked.clone();
        assert!(evicted_winner.evict_if_version(&k, 4).is_some());
        assert!(relation_key_unchanged(&checked, &evicted_winner, &k, 5));

        // Real concurrent delete (tombstone commit_version 6 > 5) -> changed
        let mut deleted_winner = checked.clone();
        deleted_winner.apply_batch_versioned(6, vec![], vec![(Timestamp(12), k.clone())]);
        assert!(!relation_key_unchanged(&checked, &deleted_winner, &k, 5));

        // Intervening tombstone GC of old tombstone (commit_version 4 <= 5) -> unchanged
        let mut tomb_checked = PagedRelationIndex::<TestDomain, TestCodomain>::new(|_, _| 8);
        tomb_checked.set_provider_fully_loaded(false);
        tomb_checked.apply_batch_versioned(4, vec![], vec![(Timestamp(7), k.clone())]);
        let mut gc_winner = tomb_checked.clone();
        assert!(gc_winner.gc_tombstone_if_version(&k, 4));
        assert!(relation_key_unchanged(&tomb_checked, &gc_winner, &k, 5));
    }

    #[test]
    fn test_basic_hash_relation_index() {
        let mut index = HashRelationIndex::new();

        let domain = TestDomain(1);
        let codomain = TestCodomain(100);
        let ts = Timestamp(42);

        // Test insert
        let old = index.insert_entry(ts, domain.clone(), codomain.clone());
        assert!(old.is_none());

        // Test lookup
        let entry = index.index_lookup(&domain).unwrap();
        assert_eq!(entry.ts, ts);
        assert_eq!(entry.value, codomain);

        // Test update
        let new_codomain = TestCodomain(200);
        let old = index.insert_entry(Timestamp(43), domain.clone(), new_codomain.clone());
        assert!(old.is_some());
        assert_eq!(old.unwrap().value, codomain);

        // Test delete
        let old = index.insert_tombstone(Timestamp(44), domain.clone());
        assert!(old.is_some());
        assert_eq!(old.unwrap().value, new_codomain);

        // Verify deletion
        assert!(index.index_lookup(&domain).is_none());
    }

    #[test]
    fn test_secondary_index_creation() {
        let index = HashRelationIndex::<TestDomain, TestCodomain>::new_with_secondary();
        assert!(index.has_secondary_index());

        let basic_index = HashRelationIndex::<TestDomain, TestCodomain>::new();
        assert!(!basic_index.has_secondary_index());
    }

    #[test]
    fn test_get_by_codomain_basic() {
        let index = HashRelationIndex::<TestDomain, TestCodomain>::new();
        let codomain = TestCodomain(100);

        // Should return empty for basic index
        let result = index.get_by_codomain(&codomain);
        assert!(result.is_empty());
    }

    #[test]
    fn test_secondary_index_relation_get_by_codomain() {
        let mut index = SecondaryIndexRelation::new();

        let domain1 = TestDomain(1);
        let domain2 = TestDomain(2);
        let domain3 = TestDomain(3);
        let codomain_a = TestCodomain(100);
        let codomain_b = TestCodomain(200);
        let ts = Timestamp(42);

        // Insert entries
        index.insert_entry(ts, domain1.clone(), codomain_a.clone());
        index.insert_entry(ts, domain2.clone(), codomain_a.clone());
        index.insert_entry(ts, domain3.clone(), codomain_b.clone());

        // Test get_by_codomain
        let result_a = index.get_by_codomain(&codomain_a);
        assert_eq!(result_a.len(), 2);
        assert!(result_a.contains(&domain1));
        assert!(result_a.contains(&domain2));

        let result_b = index.get_by_codomain(&codomain_b);
        assert_eq!(result_b.len(), 1);
        assert!(result_b.contains(&domain3));

        // Test nonexistent codomain
        let result_empty = index.get_by_codomain(&TestCodomain(999));
        assert!(result_empty.is_empty());

        // Test for_each_by_codomain
        let mut visited = Vec::new();
        index.for_each_by_codomain(&codomain_a, &mut |d| visited.push(d.clone()));
        assert_eq!(visited.len(), 2);
        assert!(visited.contains(&domain1));
        assert!(visited.contains(&domain2));
    }

    #[test]
    fn test_secondary_index_update_maintains_consistency() {
        let mut index = SecondaryIndexRelation::new();

        let domain = TestDomain(1);
        let old_codomain = TestCodomain(100);
        let new_codomain = TestCodomain(200);
        let ts = Timestamp(42);

        // Insert initial entry
        index.insert_entry(ts, domain.clone(), old_codomain.clone());

        // Verify initial state
        let result = index.get_by_codomain(&old_codomain);
        assert_eq!(result.len(), 1);
        assert!(result.contains(&domain));

        // Update to new codomain
        index.insert_entry(Timestamp(43), domain.clone(), new_codomain.clone());

        // Verify old codomain no longer has this domain
        let old_result = index.get_by_codomain(&old_codomain);
        assert!(old_result.is_empty());

        // Verify new codomain has this domain
        let new_result = index.get_by_codomain(&new_codomain);
        assert_eq!(new_result.len(), 1);
        assert!(new_result.contains(&domain));
    }

    #[test]
    fn test_secondary_index_delete_cleanup() {
        let mut index = SecondaryIndexRelation::new();

        let domain1 = TestDomain(1);
        let domain2 = TestDomain(2);
        let codomain = TestCodomain(100);
        let ts = Timestamp(42);

        // Insert two entries with same codomain
        index.insert_entry(ts, domain1.clone(), codomain.clone());
        index.insert_entry(ts, domain2.clone(), codomain.clone());

        // Verify both domains are in the codomain's set
        let result = index.get_by_codomain(&codomain);
        assert_eq!(result.len(), 2);
        assert!(result.contains(&domain1));
        assert!(result.contains(&domain2));

        // Delete one entry using insert_tombstone
        index.insert_tombstone(Timestamp(43), domain1.clone());

        // Verify only one domain remains
        let result = index.get_by_codomain(&codomain);
        assert_eq!(result.len(), 1);
        assert!(result.contains(&domain2));

        // Delete the second entry
        index.remove_entry(&domain2);

        // Verify empty set is cleaned up (no longer in secondary index)
        let result = index.get_by_codomain(&codomain);
        assert!(result.is_empty());
    }

    #[test]
    fn test_secondary_index_multiple_updates_same_domain() {
        let mut index = SecondaryIndexRelation::new();

        let domain = TestDomain(1);
        let codomain1 = TestCodomain(100);
        let codomain2 = TestCodomain(200);
        let codomain3 = TestCodomain(300);
        let ts = Timestamp(42);

        // Insert initial entry
        index.insert_entry(ts, domain.clone(), codomain1.clone());

        // Update multiple times
        index.insert_entry(Timestamp(43), domain.clone(), codomain2.clone());
        index.insert_entry(Timestamp(44), domain.clone(), codomain3.clone());

        // Verify only the latest codomain has the domain
        assert!(index.get_by_codomain(&codomain1).is_empty());
        assert!(index.get_by_codomain(&codomain2).is_empty());

        let result = index.get_by_codomain(&codomain3);
        assert_eq!(result.len(), 1);
        assert!(result.contains(&domain));
    }

    #[test]
    fn test_secondary_index_fork_consistency() {
        let mut index = SecondaryIndexRelation::new();

        let domain = TestDomain(1);
        let codomain = TestCodomain(100);
        let ts = Timestamp(42);

        // Insert entry
        index.insert_entry(ts, domain.clone(), codomain.clone());

        // Fork the index
        let forked = index.fork();

        // Verify fork has same secondary index state
        let original_result = index.get_by_codomain(&codomain);
        let forked_result = forked.get_by_codomain(&codomain);
        assert_eq!(original_result.len(), forked_result.len());
        assert_eq!(original_result, forked_result);

        // Verify fork has secondary index support
        assert!(forked.has_secondary_index());
    }

    #[test]
    fn test_secondary_index_empty_set_memory_cleanup() {
        let mut index = SecondaryIndexRelation::new();

        let domain = TestDomain(1);
        let codomain = TestCodomain(100);
        let ts = Timestamp(42);

        // Insert and then delete same entry
        index.insert_entry(ts, domain.clone(), codomain.clone());

        // Verify entry exists
        let result = index.get_by_codomain(&codomain);
        assert_eq!(result.len(), 1);

        // Delete using tombstone
        index.insert_tombstone(Timestamp(43), domain.clone());

        // Verify empty set is cleaned up
        let result = index.get_by_codomain(&codomain);
        assert!(result.is_empty());

        // Insert same codomain with different domain to verify cleanup worked
        let domain2 = TestDomain(2);
        index.insert_entry(Timestamp(44), domain2.clone(), codomain.clone());

        let result = index.get_by_codomain(&codomain);
        assert_eq!(result.len(), 1);
        assert!(result.contains(&domain2));
    }

    #[test]
    fn test_secondary_index_apply_batch_consistency() {
        let mut index = SecondaryIndexRelation::new();

        let codomain_a = TestCodomain(10);
        let codomain_b = TestCodomain(20);
        let domain1 = TestDomain(1);
        let domain2 = TestDomain(2);
        let domain3 = TestDomain(3);

        index.apply_batch(
            vec![
                (Timestamp(1), domain1.clone(), codomain_a.clone()),
                (Timestamp(1), domain2.clone(), codomain_a.clone()),
            ],
            vec![],
        );

        index.apply_batch(
            vec![(Timestamp(2), domain2.clone(), codomain_b.clone())],
            vec![
                (Timestamp(2), domain1.clone()),
                (Timestamp(2), domain3.clone()),
            ],
        );

        let a_domains = index.get_by_codomain(&codomain_a);
        assert!(a_domains.is_empty());

        let b_domains = index.get_by_codomain(&codomain_b);
        assert_eq!(b_domains.len(), 1);
        assert!(b_domains.contains(&domain2));

        assert!(index.index_lookup(&domain1).is_none());
        assert!(index.index_lookup(&domain3).is_none());
        assert_eq!(
            index.index_lookup(&domain2).map(|e| e.value.clone()),
            Some(codomain_b)
        );
    }

    #[test]
    fn test_paged_relation_index_three_states_and_accounting() {
        let mut idx =
            PagedRelationIndex::<TestDomain, TestCodomain>::new(|_, v| (v.0 as usize) * 10);
        idx.set_provider_fully_loaded(false);
        assert!(idx.is_paged());
        assert_eq!(idx.total_bytes(), 0);
        assert_eq!(idx.tombstone_count(), 0);
        assert_eq!(idx.len(), 0);

        let k1 = TestDomain(1);
        let k2 = TestDomain(2);

        // Versioned insert
        idx.apply_batch_versioned(
            5,
            vec![(Timestamp(10), k1.clone(), TestCodomain(3))],
            vec![],
        );
        assert_eq!(idx.total_bytes(), 30);
        assert_eq!(idx.len(), 1);
        assert_eq!(
            idx.lookup_state(&k1),
            IndexLookup::Present {
                entry: &Entry {
                    ts: Timestamp(10),
                    value: TestCodomain(3),
                },
                commit_version: 5,
            }
        );

        // Fault-in skips existing Present key, inserts NotLoaded key with commit_version 0
        assert!(!idx.insert_fault_in(Timestamp(1), k1.clone(), TestCodomain(9)));
        assert!(idx.insert_fault_in(Timestamp(2), k2.clone(), TestCodomain(4)));
        assert_eq!(idx.total_bytes(), 70);
        assert_eq!(idx.len(), 2);

        // Tombstone replaces Present and tracks tombstone_count
        idx.apply_batch_versioned(6, vec![], vec![(Timestamp(11), k1.clone())]);
        assert_eq!(idx.total_bytes(), 40);
        assert_eq!(idx.tombstone_count(), 1);
        assert_eq!(idx.len(), 1);
        assert_eq!(idx.iter().count(), 1);
        assert_eq!(
            idx.lookup_state(&k1),
            IndexLookup::Tombstone {
                ts: Timestamp(11),
                commit_version: 6,
            }
        );

        // Fault-in must NEVER overwrite a Tombstone
        assert!(!idx.insert_fault_in(Timestamp(10), k1.clone(), TestCodomain(3)));
        assert_eq!(idx.tombstone_count(), 1);

        // Eviction checks exact commit_version
        assert_eq!(idx.evict_if_version(&k2, 1), None);
        assert_eq!(idx.evict_if_version(&k2, 0), Some(40));
        assert_eq!(idx.total_bytes(), 0);
        assert_eq!(idx.len(), 0);
        assert_eq!(idx.lookup_state(&k2), IndexLookup::NotLoaded);

        // Tombstone GC checks exact commit_version
        assert!(!idx.gc_tombstone_if_version(&k1, 5));
        assert!(idx.gc_tombstone_if_version(&k1, 6));
        assert_eq!(idx.tombstone_count(), 0);
        assert_eq!(idx.lookup_state(&k1), IndexLookup::NotLoaded);
    }
}
