use crate::clock::{Dot, VersionVector};
use std::collections::{BTreeMap, BTreeSet};

/// Causal node identifier in a sequence CRDT (`None` = virtual left sentinel `ROOT`).
pub type NodeId = Option<Dot>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeqNode<T: Clone> {
    pub id: Dot,
    pub value: T,
    pub left_origin: NodeId,
    pub right_origin: NodeId,
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeqOp<T: Clone> {
    Insert {
        id: Dot,
        value: T,
        left_origin: NodeId,
        right_origin: NodeId,
    },
    Delete {
        target: Dot,
    },
}

/// Fugue-inspired causal tree sequence CRDT that prevents concurrent typing interleaving
/// and buffers out-of-order causal operations until their parent origins arrive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceCrdt<T: Clone + PartialEq> {
    nodes: BTreeMap<Dot, SeqNode<T>>,
    /// Maps `left_origin` -> ordered child `Dot`s.
    children: BTreeMap<NodeId, Vec<Dot>>,
    /// Delete tombstones received before their target `Insert` arrived.
    pending_deletes: BTreeSet<Dot>,
    /// Out-of-order `Insert` ops waiting on `left_origin` or `right_origin`.
    pending_inserts: BTreeMap<Dot, SeqOp<T>>,
}

impl<T: Clone + PartialEq> Default for SequenceCrdt<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone + PartialEq> SequenceCrdt<T> {
    pub fn new() -> Self {
        Self {
            nodes: BTreeMap::new(),
            children: BTreeMap::new(),
            pending_deletes: BTreeSet::new(),
            pending_inserts: BTreeMap::new(),
        }
    }

    pub fn pending_count(&self) -> usize {
        self.pending_inserts.len() + self.pending_deletes.len()
    }

    pub fn total_nodes(&self) -> usize {
        self.nodes.len()
    }

    /// Materializes the visible sequence in left-to-right document order.
    pub fn to_vec(&self) -> Vec<T> {
        let mut out = Vec::new();
        self.traverse(None, &mut |node| {
            if !node.deleted {
                out.push(node.value.clone());
            }
        });
        out
    }

    /// Returns visible `(Dot, &T)` pairs in document order.
    pub fn visible_entries(&self) -> Vec<(Dot, &T)> {
        let mut out = Vec::new();
        self.traverse_ref(None, &mut |node| {
            if !node.deleted {
                out.push((node.id, &node.value));
            }
        });
        out
    }

    fn traverse(&self, parent: NodeId, visit: &mut impl FnMut(&SeqNode<T>)) {
        if let Some(kids) = self.children.get(&parent) {
            for &child_id in kids {
                if let Some(node) = self.nodes.get(&child_id) {
                    visit(node);
                    self.traverse(Some(child_id), visit);
                }
            }
        }
    }

    fn traverse_ref<'a>(&'a self, parent: NodeId, visit: &mut impl FnMut(&'a SeqNode<T>)) {
        if let Some(kids) = self.children.get(&parent) {
            for &child_id in kids {
                if let Some(node) = self.nodes.get(&child_id) {
                    visit(node);
                    self.traverse_ref(Some(child_id), visit);
                }
            }
        }
    }

    /// Prepares an `Insert` operation at visible index `idx` (clamped to `len`).
    pub fn prepare_insert(&self, idx: usize, id: Dot, value: T) -> SeqOp<T> {
        let visible = self.visible_entries();
        let clamped = idx.min(visible.len());

        let left_origin = if clamped == 0 {
            None
        } else {
            Some(visible[clamped - 1].0)
        };

        // Right origin is the immediate visible successor at insertion time (if any)
        let right_origin = if clamped < visible.len() {
            Some(visible[clamped].0)
        } else {
            None
        };

        SeqOp::Insert {
            id,
            value,
            left_origin,
            right_origin,
        }
    }

    /// Prepares a `Delete` operation for the visible element at `idx`.
    pub fn prepare_delete(&self, idx: usize) -> Option<SeqOp<T>> {
        let visible = self.visible_entries();
        let (target, _) = visible.get(idx)?;
        Some(SeqOp::Delete { target: *target })
    }

    /// Applies a `SeqOp` idempotently, buffering if causal parents have not arrived yet.
    pub fn apply(&mut self, op: SeqOp<T>) {
        match op {
            SeqOp::Delete { target } => {
                if let Some(node) = self.nodes.get_mut(&target) {
                    node.deleted = true;
                } else {
                    self.pending_deletes.insert(target);
                }
            }
            SeqOp::Insert {
                id,
                value,
                left_origin,
                right_origin,
            } => {
                if self.nodes.contains_key(&id) {
                    return; // Idempotent duplicate
                }
                if !self.parents_ready(left_origin, right_origin) {
                    self.pending_inserts.insert(
                        id,
                        SeqOp::Insert {
                            id,
                            value,
                            left_origin,
                            right_origin,
                        },
                    );
                    return;
                }
                self.integrate_node(id, value, left_origin, right_origin);
                self.drain_pending();
            }
        }
    }

    fn parents_ready(&self, left: NodeId, right: NodeId) -> bool {
        let left_ok = left.is_none_or(|d| self.nodes.contains_key(&d));
        let right_ok = right.is_none_or(|d| self.nodes.contains_key(&d));
        left_ok && right_ok
    }

    fn drain_pending(&mut self) {
        loop {
            let ready_ids: Vec<Dot> = self
                .pending_inserts
                .iter()
                .filter_map(|(&id, op)| match op {
                    SeqOp::Insert {
                        left_origin,
                        right_origin,
                        ..
                    } if self.parents_ready(*left_origin, *right_origin) => Some(id),
                    _ => None,
                })
                .collect();

            if ready_ids.is_empty() {
                break;
            }

            for id in ready_ids {
                if let Some(SeqOp::Insert {
                    id,
                    value,
                    left_origin,
                    right_origin,
                }) = self.pending_inserts.remove(&id)
                {
                    if !self.nodes.contains_key(&id) {
                        self.integrate_node(id, value, left_origin, right_origin);
                    }
                }
            }
        }
    }

    fn integrate_node(
        &mut self,
        id: Dot,
        value: T,
        left_origin: NodeId,
        right_origin: NodeId,
    ) {
        let deleted = self.pending_deletes.remove(&id);
        let node = SeqNode {
            id,
            value,
            left_origin,
            right_origin,
            deleted,
        };
        self.nodes.insert(id, node);

        // Compute linear position map of existing nodes for Fugue right-origin tie-breaking
        let mut rank_map: BTreeMap<Dot, usize> = BTreeMap::new();
        let mut idx = 0usize;
        self.traverse_ref(None, &mut |n| {
            rank_map.insert(n.id, idx);
            idx += 1;
        });

        let siblings = self.children.entry(left_origin).or_default();
        let new_right_rank = right_origin.and_then(|r| rank_map.get(&r).copied()).unwrap_or(usize::MAX);

        // Fugue sibling ordering:
        // 1. Siblings whose `right_origin` appears earlier in the document come FIRST.
        // 2. If `right_origin` is identical (concurrent typing at the exact same gap),
        //    higher `Dot` (`peer`, `seq`) sorts first—keeping each peer's contiguous typing block intact!
        let pos = siblings.partition_point(|&sib_id| {
            let sib = &self.nodes[&sib_id];
            let sib_right_rank = sib
                .right_origin
                .and_then(|r| rank_map.get(&r).copied())
                .unwrap_or(usize::MAX);

            if sib_right_rank != new_right_rank {
                sib_right_rank < new_right_rank
            } else {
                sib.id > id
            }
        });

        siblings.insert(pos, id);
    }

    /// Garbage-collects deleted leaf tombstones whose `Dot` is causally stable across all peers.
    pub fn compact_tombstones(&mut self, stable_frontier: &VersionVector) -> usize {
        let removable: Vec<Dot> = self
            .nodes
            .iter()
            .filter_map(|(&dot, node)| {
                let has_children = self
                    .children
                    .get(&Some(dot))
                    .is_some_and(|kids| !kids.is_empty());
                if node.deleted && !has_children && stable_frontier.contains(dot) {
                    Some(dot)
                } else {
                    None
                }
            })
            .collect();

        for dot in &removable {
            if let Some(node) = self.nodes.remove(dot)
                && let Some(siblings) = self.children.get_mut(&node.left_origin)
            {
                siblings.retain(|d| d != dot);
            }
            self.children.remove(&Some(*dot));
        }

        removable.len()
    }
}

impl SequenceCrdt<char> {
    pub fn to_string_text(&self) -> String {
        self.to_vec().into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_typing_does_not_interleave_and_converges() {
        let mut peer_a = SequenceCrdt::new();
        let mut peer_b = SequenceCrdt::new();

        // Peer A types "Hello" offline at index 0..5
        let mut ops_a = Vec::new();
        for (i, ch) in "Hello".chars().enumerate() {
            let op = peer_a.prepare_insert(i, Dot::new(1, (i + 1) as u64), ch);
            peer_a.apply(op.clone());
            ops_a.push(op);
        }

        // Peer B concurrently types "World" offline at index 0..5
        let mut ops_b = Vec::new();
        for (i, ch) in "World".chars().enumerate() {
            let op = peer_b.prepare_insert(i, Dot::new(2, (i + 1) as u64), ch);
            peer_b.apply(op.clone());
            ops_b.push(op);
        }

        // Deliver ops in reverse/shuffled order across peers
        for op in ops_b.into_iter().rev() {
            peer_a.apply(op);
        }
        for op in ops_a {
            peer_b.apply(op);
        }

        assert_eq!(peer_a.pending_count(), 0);
        assert_eq!(peer_b.pending_count(), 0);
        assert_eq!(peer_a.to_string_text(), peer_b.to_string_text());
        // Must be contiguous ("WorldHello"), NEVER interleaved like "WHeolrllod"!
        assert_eq!(peer_a.to_string_text(), "WorldHello");
    }

    #[test]
    fn buffers_out_of_order_inserts_and_deletes_until_causal_parents_arrive() {
        let mut src = SequenceCrdt::new();
        let op1 = src.prepare_insert(0, Dot::new(1, 1), 'A');
        src.apply(op1.clone());
        let op2 = src.prepare_insert(1, Dot::new(1, 2), 'B');
        src.apply(op2.clone());
        let op3 = src.prepare_delete(1).unwrap(); // deletes 'B' @ Dot(1, 2)
        src.apply(op3.clone());

        // Deliver in completely reversed causal order: Delete('B') -> Insert('B') -> Insert('A')
        let mut dst = SequenceCrdt::new();
        dst.apply(op3);
        assert_eq!(dst.pending_count(), 1);
        dst.apply(op2);
        assert_eq!(dst.pending_count(), 2);
        assert_eq!(dst.to_string_text(), "");

        // Once root 'A' arrives, both buffered 'B' and its deletion drain immediately
        dst.apply(op1);
        assert_eq!(dst.pending_count(), 0);
        assert_eq!(dst.to_string_text(), "A");
    }
}