use crate::clock::{Dot, HybridTimestamp, VersionVector};
use std::collections::{BTreeMap, BTreeSet};

/// Causal Observed-Remove Set (OR-Set) with Add-Wins semantics and delta-state merging.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrSet<T: Ord + Clone> {
    /// Maps each active element to the set of causal Dots currently keeping it alive.
    entries: BTreeMap<T, BTreeSet<Dot>>,
    /// Dots that have been removed (tombstones) so delayed duplicate deltas cannot resurrect them.
    tombstones: BTreeSet<Dot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrSetDelta<T: Ord + Clone> {
    pub added: Vec<(T, Dot)>,
    pub removed: BTreeSet<Dot>,
}

impl<T: Ord + Clone> OrSet<T> {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            tombstones: BTreeSet::new(),
        }
    }

    pub fn contains(&self, elem: &T) -> bool {
        self.entries
            .get(elem)
            .is_some_and(|dots| !dots.is_empty())
    }

    pub fn elements(&self) -> Vec<&T> {
        self.entries
            .iter()
            .filter_map(|(k, dots)| if dots.is_empty() { None } else { Some(k) })
            .collect()
    }

    pub fn tombstone_count(&self) -> usize {
        self.tombstones.len()
    }

    /// Generates an add delta for `elem` tagged with causal `dot`.
    pub fn prepare_add(&self, elem: T, dot: Dot) -> OrSetDelta<T> {
        OrSetDelta {
            added: vec![(elem, dot)],
            removed: BTreeSet::new(),
        }
    }

    /// Generates a remove delta capturing only the currently observed Dots for `elem`.
    pub fn prepare_remove(&self, elem: &T) -> OrSetDelta<T> {
        let removed = self.entries.get(elem).cloned().unwrap_or_default();
        OrSetDelta {
            added: Vec::new(),
            removed,
        }
    }

    /// Applies a delta idempotently and commutatively.
    pub fn apply_delta(&mut self, delta: &OrSetDelta<T>) {
        for &dot in &delta.removed {
            self.tombstones.insert(dot);
        }

        for (elem, dot) in &delta.added {
            if !self.tombstones.contains(dot) {
                self.entries.entry(elem.clone()).or_default().insert(*dot);
            }
        }

        if !delta.removed.is_empty() {
            self.entries.retain(|_, dots| {
                dots.retain(|d| !self.tombstones.contains(d));
                !dots.is_empty()
            });
        }
    }

    /// Merges full state from another replica (join-semilattice `⊔`).
    pub fn merge(&mut self, other: &Self) {
        self.tombstones.extend(other.tombstones.iter().copied());
        for (elem, dots) in &other.entries {
            let target = self.entries.entry(elem.clone()).or_default();
            for &dot in dots {
                if !self.tombstones.contains(&dot) {
                    target.insert(dot);
                }
            }
        }
        self.entries.retain(|_, dots| {
            dots.retain(|d| !self.tombstones.contains(d));
            !dots.is_empty()
        });
    }

    /// Garbage-collects tombstones that have been causally observed by all replicas.
    pub fn compact_tombstones(&mut self, stable_frontier: &VersionVector) {
        self.tombstones.retain(|dot| !stable_frontier.contains(*dot));
    }
}

/// Causal Observed-Remove Map storing Last-Write-Wins (LWW) byte values per key.
/// Concurrent `set` vs `remove` resolves in favor of `set` (Add-Wins); concurrent `set` vs `set`
/// resolves deterministically via `HybridTimestamp`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CausalLwwMap {
    entries: BTreeMap<Vec<u8>, BTreeMap<Dot, (HybridTimestamp, Vec<u8>)>>,
    tombstones: BTreeSet<Dot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapDelta {
    pub puts: Vec<(Vec<u8>, Dot, HybridTimestamp, Vec<u8>)>,
    pub removed_dots: BTreeSet<Dot>,
}

impl CausalLwwMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        let versions = self.entries.get(key)?;
        versions
            .values()
            .max_by_key(|(ts, _)| *ts)
            .map(|(_, val)| val.as_slice())
    }

    pub fn keys(&self) -> Vec<&[u8]> {
        self.entries
            .iter()
            .filter_map(|(k, v)| if v.is_empty() { None } else { Some(k.as_slice()) })
            .collect()
    }

    pub fn prepare_put(
        &self,
        key: Vec<u8>,
        value: Vec<u8>,
        dot: Dot,
        ts: HybridTimestamp,
    ) -> MapDelta {
        // Supersede any locally observed versions of `key` while adding the new `(dot, ts, value)`
        let removed_dots = self
            .entries
            .get(&key)
            .map(|m| m.keys().copied().collect())
            .unwrap_or_default();
        MapDelta {
            puts: vec![(key, dot, ts, value)],
            removed_dots,
        }
    }

    pub fn prepare_delete(&self, key: &[u8]) -> MapDelta {
        let removed_dots = self
            .entries
            .get(key)
            .map(|m| m.keys().copied().collect())
            .unwrap_or_default();
        MapDelta {
            puts: Vec::new(),
            removed_dots,
        }
    }

    pub fn apply_delta(&mut self, delta: &MapDelta) {
        for &dot in &delta.removed_dots {
            self.tombstones.insert(dot);
        }

        for (key, dot, ts, val) in &delta.puts {
            if !self.tombstones.contains(dot) {
                self.entries
                    .entry(key.clone())
                    .or_default()
                    .insert(*dot, (*ts, val.clone()));
            }
        }

        if !delta.removed_dots.is_empty() {
            self.entries.retain(|_, versions| {
                versions.retain(|dot, _| !self.tombstones.contains(dot));
                !versions.is_empty()
            });
        }
    }

    pub fn compact_tombstones(&mut self, stable_frontier: &VersionVector) {
        self.tombstones.retain(|dot| !stable_frontier.contains(*dot));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orset_enforces_add_wins_and_commutativity() {
        let mut replica_a = OrSet::new();
        let mut replica_b = OrSet::new();

        // Both replicas initially see "tag:urgent" @ Dot(1, 1)
        let d_init = replica_a.prepare_add("tag:urgent".to_string(), Dot::new(1, 1));
        replica_a.apply_delta(&d_init);
        replica_b.apply_delta(&d_init);

        // Network partition:
        // Replica A removes "tag:urgent" (observes Dot(1, 1))
        let d_rem = replica_a.prepare_remove(&"tag:urgent".to_string());
        replica_a.apply_delta(&d_rem);

        // Replica B concurrently re-adds "tag:urgent" @ Dot(2, 1)
        let d_add = replica_b.prepare_add("tag:urgent".to_string(), Dot::new(2, 1));
        replica_b.apply_delta(&d_add);

        // Reconcile in both directions (including duplicate delivery)
        replica_a.apply_delta(&d_add);
        replica_a.apply_delta(&d_add);
        replica_b.apply_delta(&d_rem);

        assert_eq!(replica_a, replica_b);
        assert!(replica_a.contains(&"tag:urgent".to_string()));
    }

    #[test]
    fn causal_lww_map_resolves_concurrent_puts_and_deletes() {
        let mut m1 = CausalLwwMap::new();
        let mut m2 = CausalLwwMap::new();

        let put_init = m1.prepare_put(
            b"theme".to_vec(),
            b"light".to_vec(),
            Dot::new(1, 1),
            HybridTimestamp {
                physical_ms: 100,
                logical: 0,
                peer: 1,
            },
        );
        m1.apply_delta(&put_init);
        m2.apply_delta(&put_init);

        // m1 deletes "theme", while m2 concurrently updates "theme" -> "noir"
        let del = m1.prepare_delete(b"theme");
        m1.apply_delta(&del);

        let put_noir = m2.prepare_put(
            b"theme".to_vec(),
            b"noir".to_vec(),
            Dot::new(2, 1),
            HybridTimestamp {
                physical_ms: 105,
                logical: 0,
                peer: 2,
            },
        );
        m2.apply_delta(&put_noir);

        m1.apply_delta(&put_noir);
        m2.apply_delta(&del);

        assert_eq!(m1, m2);
        assert_eq!(m1.get(b"theme"), Some(b"noir".as_slice()));
    }
}