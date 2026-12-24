//! In-memory copies of shreds recently inserted into the `Original` shred
//! columns, kept so erasure recovery can gather an erasure set's shreds
//! without RocksDB reads, together with each shred's Merkle leaf so the
//! rebuild does not hash received shreds again.
//!
//! Opt-in with `AGAVE_RECOVERY_SHRED_CACHE=1`. Correctness rests on the cache
//! never holding a shred that differs from what the `Original` column holds at
//! the same index:
//! - shreds are added only after the insert call that stored them committed;
//! - untrusted inserts never overwrite an existing index, and trusted inserts
//!   (which can) remove the slots they touched from the cache;
//! - purges remove their slot range after they committed. The ledger cleanup
//!   purge runs without the insert lock, so an insert that committed before it
//!   can re-add shreds of a purged slot; that purge only covers slots at or
//!   below root, and every cache update first drops those (`prune`);
//! - lookups happen only after the slot's `Index` says the shred is present.

use {
    crate::shred::{ErasureSetId, Shred, ShredId, merkle},
    solana_clock::Slot,
    solana_hash::Hash,
    std::collections::{BTreeMap, BTreeSet, HashMap},
};

/// Environment variable enabling the cache when set to `1`.
pub(crate) const RECOVERY_SHRED_CACHE_ENV: &str = "AGAVE_RECOVERY_SHRED_CACHE";

/// At most this many erasure sets are cached (each up to 64 shreds of ~1.2 KB,
/// so ~46 MB worst case). The lowest (oldest) sets are evicted first.
pub(crate) const MAX_CACHED_ERASURE_SETS: usize = 512;

/// At most this many already-rebuilt erasure set ids are remembered.
const MAX_REBUILT_ERASURE_SETS: usize = 8192;

pub(crate) fn enabled_from_env() -> bool {
    std::env::var(RECOVERY_SHRED_CACHE_ENV).is_ok_and(|value| value == "1")
}

#[derive(Clone)]
pub(crate) struct CachedShred {
    pub(crate) shred: Shred,
    /// The shred's Merkle leaf, hashed from `shred`'s own payload.
    pub(crate) merkle_leaf: Hash,
}

#[derive(Default)]
pub(crate) struct RecoveryShredCache {
    sets: BTreeMap<ErasureSetId, HashMap<ShredId, CachedShred>>,
    /// Erasure sets already rebuilt: shreds arriving for them later are not
    /// cached, since a set is rebuilt once (or, before SIMD-0504, again only
    /// while data shreds are still missing, which then reads RocksDB).
    rebuilt: BTreeSet<ErasureSetId>,
    num_shreds: usize,
}

impl RecoveryShredCache {
    #[cfg(test)]
    pub(crate) fn get(&self, erasure_set: ErasureSetId, id: &ShredId) -> Option<&CachedShred> {
        self.sets.get(&erasure_set)?.get(id)
    }

    /// The set's cached shreds (cheap clones: payloads are shared), so the
    /// caller can release the lock before reading anything else.
    pub(crate) fn set_snapshot(
        &self,
        erasure_set: ErasureSetId,
    ) -> Option<HashMap<ShredId, CachedShred>> {
        self.sets.get(&erasure_set).cloned()
    }

    /// Caches a byte copy of `shred` (so the cache never pins a larger receive
    /// buffer) with its Merkle leaf, unless its erasure set was already
    /// rebuilt. Shreds that fail to parse or hash are skipped.
    pub(crate) fn insert(&mut self, shred: &Shred) {
        let erasure_set = shred.erasure_set();
        if self.rebuilt.contains(&erasure_set) {
            return;
        }
        let Ok(shred) = Shred::new_from_serialized_shred(shred.payload().to_vec()) else {
            return;
        };
        let Ok(merkle_leaf) = merkle::merkle_leaf(&shred) else {
            return;
        };
        let cached = CachedShred { shred, merkle_leaf };
        let id = cached.shred.id();
        if self
            .sets
            .entry(erasure_set)
            .or_default()
            .insert(id, cached)
            .is_none()
        {
            self.num_shreds += 1;
        }
    }

    /// Drops the set's shreds and stops caching it.
    pub(crate) fn mark_rebuilt(&mut self, erasure_set: ErasureSetId) {
        self.remove_set(erasure_set);
        self.rebuilt.insert(erasure_set);
        while self.rebuilt.len() > MAX_REBUILT_ERASURE_SETS {
            self.rebuilt.pop_first();
        }
    }

    /// Drops the set's shreds.
    pub(crate) fn remove_set(&mut self, erasure_set: ErasureSetId) {
        if let Some(shreds) = self.sets.remove(&erasure_set) {
            self.num_shreds -= shreds.len();
        }
    }

    /// Forgets everything about slots in `[from_slot, to_slot]` (purged).
    pub(crate) fn remove_slot_range(&mut self, from_slot: Slot, to_slot: Slot) {
        let in_range =
            |erasure_set: &ErasureSetId| (from_slot..=to_slot).contains(&erasure_set.slot());
        self.retain_sets(|erasure_set| !in_range(erasure_set));
        self.rebuilt.retain(|erasure_set| !in_range(erasure_set));
    }

    /// Forgets everything about slots at or below `root`, then evicts the
    /// lowest sets beyond `MAX_CACHED_ERASURE_SETS`.
    pub(crate) fn prune(&mut self, root: Slot) {
        // Erasure sets order by slot first, so this splits off slots > root.
        let first_kept = ErasureSetId::new(root.saturating_add(1), 0);
        let kept = self.sets.split_off(&first_kept);
        let dropped = std::mem::replace(&mut self.sets, kept);
        self.num_shreds -= dropped.values().map(HashMap::len).sum::<usize>();
        self.rebuilt = self.rebuilt.split_off(&first_kept);
        while self.sets.len() > MAX_CACHED_ERASURE_SETS {
            if let Some((_, shreds)) = self.sets.pop_first() {
                self.num_shreds -= shreds.len();
            }
        }
    }

    pub(crate) fn num_shreds(&self) -> usize {
        self.num_shreds
    }

    fn retain_sets(&mut self, keep: impl Fn(&ErasureSetId) -> bool) {
        let num_shreds = &mut self.num_shreds;
        self.sets.retain(|erasure_set, shreds| {
            let keep = keep(erasure_set);
            if !keep {
                *num_shreds -= shreds.len();
            }
            keep
        });
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::shred::{ProcessShredsStats, Shredder},
        solana_entry::entry::create_ticks,
        solana_keypair::Keypair,
    };

    fn make_shreds(slot: Slot) -> Vec<Shred> {
        let (data, code) = Shredder::new(slot, slot - 1, 0, 0)
            .unwrap()
            .entries_to_merkle_shreds_for_tests(
                &Keypair::new(),
                &create_ticks(100, 0, Hash::default()),
                true, // is_last_in_slot
                Hash::new_unique(),
                0, // next_shred_index
                0, // next_code_index
                &mut ProcessShredsStats::default(),
            );
        data.into_iter().chain(code).collect()
    }

    #[test]
    fn test_insert_get_and_leaf() {
        let shreds = make_shreds(5);
        let mut cache = RecoveryShredCache::default();
        for shred in &shreds {
            cache.insert(shred);
        }
        assert_eq!(cache.num_shreds(), shreds.len());
        for shred in &shreds {
            let cached = cache.get(shred.erasure_set(), &shred.id()).unwrap();
            assert_eq!(&cached.shred, shred);
            assert_eq!(cached.merkle_leaf, merkle::merkle_leaf(shred).unwrap());
        }
        // Re-inserting the same shreds does not double count.
        cache.insert(&shreds[0]);
        assert_eq!(cache.num_shreds(), shreds.len());
    }

    #[test]
    fn test_mark_rebuilt_stops_caching() {
        let shreds = make_shreds(5);
        let erasure_set = shreds[0].erasure_set();
        let mut cache = RecoveryShredCache::default();
        cache.insert(&shreds[0]);
        cache.mark_rebuilt(erasure_set);
        assert_eq!(cache.num_shreds(), 0);
        cache.insert(&shreds[1]);
        assert!(cache.get(erasure_set, &shreds[1].id()).is_none());
        // A purge forgets the rebuilt mark, so a re-received slot is cached again.
        cache.remove_slot_range(5, 5);
        cache.insert(&shreds[1]);
        assert!(cache.get(erasure_set, &shreds[1].id()).is_some());
    }

    #[test]
    fn test_remove_and_prune() {
        let mut cache = RecoveryShredCache::default();
        for slot in [5, 6, 7] {
            cache.insert(&make_shreds(slot)[0]);
        }
        assert_eq!(cache.num_shreds(), 3);
        cache.remove_slot_range(6, 6);
        assert_eq!(cache.num_shreds(), 2);
        cache.prune(5);
        assert_eq!(cache.num_shreds(), 1);
        assert!(cache.sets.keys().all(|erasure_set| erasure_set.slot() == 7));
        cache.remove_set(ErasureSetId::new(7, 0));
        assert_eq!(cache.num_shreds(), 0);
    }

    #[test]
    fn test_prune_evicts_lowest_beyond_capacity() {
        let shred = &make_shreds(5)[0];
        let mut cache = RecoveryShredCache::default();
        for fec_set_index in 0..(MAX_CACHED_ERASURE_SETS as u32 + 3) {
            // Distinct sets; the cached shred itself does not matter here.
            let erasure_set = ErasureSetId::new(5, fec_set_index * 32);
            let cached = CachedShred {
                shred: shred.clone(),
                merkle_leaf: Hash::default(),
            };
            cache
                .sets
                .entry(erasure_set)
                .or_default()
                .insert(shred.id(), cached);
            cache.num_shreds += 1;
        }
        cache.prune(0);
        assert_eq!(cache.sets.len(), MAX_CACHED_ERASURE_SETS);
        assert_eq!(cache.num_shreds(), MAX_CACHED_ERASURE_SETS);
        assert_eq!(
            cache.sets.keys().next(),
            Some(&ErasureSetId::new(5, 3 * 32))
        );
    }
}
