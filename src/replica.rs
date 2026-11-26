use crate::clock::{Dot, HybridLogicalClock, PeerId, VersionVector};
use crate::orset::{CausalLwwMap, OrSet};
use crate::sequence::SequenceCrdt;
use crate::wire::{crc32c, CausalOp, CausalOpKind, SyncMessage};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Append-only CRC32C-guarded binary OpLog for local-first persistence across restarts.
pub struct OpLogStore {
    file: File,
    bytes_written: u64,
}

impl OpLogStore {
    pub fn open(path: impl AsRef<Path>) -> io::Result<(Self, Vec<CausalOp>)> {
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(path)?;

        let mut raw = Vec::new();
        file.seek(SeekFrom::Start(0))?;
        file.read_to_end(&mut raw)?;

        let mut ops = Vec::new();
        let mut valid_offset = 0usize;

        while valid_offset + 8 <= raw.len() {
            let expected_crc =
                u32::from_le_bytes(raw[valid_offset..valid_offset + 4].try_into().unwrap());
            let len = u32::from_le_bytes(raw[valid_offset + 4..valid_offset + 8].try_into().unwrap())
                as usize;

            let Some(end) = valid_offset.checked_add(8).and_then(|o| o.checked_add(len)) else {
                break;
            };
            if end > raw.len() {
                break;
            }
            let payload = &raw[valid_offset + 8..end];
            if crc32c(payload) != expected_crc {
                break;
            }
            match CausalOp::decode(payload) {
                Some((op, consumed)) if consumed == payload.len() => {
                    ops.push(op);
                    valid_offset = end;
                }
                _ => break,
            }
        }

        if valid_offset < raw.len() {
            file.set_len(valid_offset as u64)?;
            file.sync_data()?;
        }
        file.seek(SeekFrom::End(0))?;

        Ok((
            Self {
                file,
                bytes_written: valid_offset as u64,
            },
            ops,
        ))
    }

    pub fn append(&mut self, op: &CausalOp) -> io::Result<()> {
        let mut payload = Vec::new();
        op.encode(&mut payload);
        let crc = crc32c(&payload);
        let len = payload.len() as u32;

        let mut frame = Vec::with_capacity(8 + payload.len());
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&payload);

        self.file.write_all(&frame)?;
        self.file.sync_data()?;
        self.bytes_written += frame.len() as u64;
        Ok(())
    }

    pub fn size(&self) -> u64 {
        self.bytes_written
    }
}

/// Complete local-first replica managing KV state, tags, collaborative text, and delta sync.
pub struct MeridianReplica {
    pub peer_id: PeerId,
    clock: HybridLogicalClock,
    local_seq: u64,
    vv: VersionVector,
    peer_frontiers: BTreeMap<PeerId, VersionVector>,
    oplog: BTreeMap<Dot, CausalOp>,
    disk_log: Option<OpLogStore>,
    pub kv: CausalLwwMap,
    pub tags: OrSet<Vec<u8>>,
    pub text: SequenceCrdt<char>,
}

impl MeridianReplica {
    /// Creates an in-memory replica (ideal for deterministic simulation).
    pub fn new_in_memory(peer_id: PeerId) -> Self {
        Self {
            peer_id,
            clock: HybridLogicalClock::new(peer_id),
            local_seq: 0,
            vv: VersionVector::new(),
            peer_frontiers: BTreeMap::new(),
            oplog: BTreeMap::new(),
            disk_log: None,
            kv: CausalLwwMap::new(),
            tags: OrSet::new(),
            text: SequenceCrdt::new(),
        }
    }

    /// Opens or recovers a disk-backed replica from `oplog_path`.
    pub fn open_persistent(peer_id: PeerId, oplog_path: impl AsRef<Path>) -> io::Result<Self> {
        let (store, recovered_ops) = OpLogStore::open(oplog_path)?;
        let mut replica = Self::new_in_memory(peer_id);
        for op in recovered_ops {
            if op.dot.peer == peer_id && op.dot.seq > replica.local_seq {
                replica.local_seq = op.dot.seq;
            }
            replica.integrate_op(op, 0, false)?;
        }
        replica.disk_log = Some(store);
        Ok(replica)
    }

    pub fn version_vector(&self) -> &VersionVector {
        &self.vv
    }

    pub fn oplog_len(&self) -> usize {
        self.oplog.len()
    }

    fn next_dot(&mut self) -> Dot {
        self.local_seq += 1;
        Dot::new(self.peer_id, self.local_seq)
    }

    fn commit_local_op(&mut self, op: CausalOp) -> io::Result<CausalOp> {
        self.integrate_op(op.clone(), op.ts.physical_ms, true)?;
        Ok(op)
    }

    fn integrate_op(&mut self, op: CausalOp, wall_ms: u64, persist: bool) -> io::Result<()> {
        if self.oplog.contains_key(&op.dot) {
            return Ok(());
        }

        if op.dot.peer != self.peer_id {
            self.clock.observe(op.ts, wall_ms);
        }

        match &op.kind {
            CausalOpKind::MapDelta(delta) => self.kv.apply_delta(delta),
            CausalOpKind::SetDelta(delta) => self.tags.apply_delta(delta),
            CausalOpKind::SeqOp(seq_op) => {
                let char_op = match seq_op {
                    crate::sequence::SeqOp::Insert {
                        id,
                        value,
                        left_origin,
                        right_origin,
                    } => crate::sequence::SeqOp::Insert {
                        id: *id,
                        value: char::from_u32(*value).unwrap_or('\u{FFFD}'),
                        left_origin: *left_origin,
                        right_origin: *right_origin,
                    },
                    crate::sequence::SeqOp::Delete { target } => {
                        crate::sequence::SeqOp::Delete { target: *target }
                    }
                };
                self.text.apply(char_op);
            }
        }

        if persist && let Some(store) = &mut self.disk_log {
            store.append(&op)?;
        }

        self.oplog.insert(op.dot, op);
        self.advance_contiguous_vv();
        Ok(())
    }

    fn advance_contiguous_vv(&mut self) {
        let peers: Vec<PeerId> = self.oplog.keys().map(|d| d.peer).collect();
        for peer in peers {
            let mut cursor = self.vv.get(peer);
            while self.oplog.contains_key(&Dot::new(peer, cursor + 1)) {
                cursor += 1;
                self.vv.observe(Dot::new(peer, cursor));
            }
        }
    }

    // --- Local Mutation API ---

    pub fn put(&mut self, key: &[u8], value: &[u8], wall_ms: u64) -> io::Result<CausalOp> {
        let dot = self.next_dot();
        let ts = self.clock.tick(wall_ms);
        let delta = self.kv.prepare_put(key.to_vec(), value.to_vec(), dot, ts);
        self.commit_local_op(CausalOp {
            dot,
            ts,
            kind: CausalOpKind::MapDelta(delta),
        })
    }

    pub fn delete_key(&mut self, key: &[u8], wall_ms: u64) -> io::Result<CausalOp> {
        let dot = self.next_dot();
        let ts = self.clock.tick(wall_ms);
        let delta = self.kv.prepare_delete(key);
        self.commit_local_op(CausalOp {
            dot,
            ts,
            kind: CausalOpKind::MapDelta(delta),
        })
    }

    pub fn add_tag(&mut self, tag: &[u8], wall_ms: u64) -> io::Result<CausalOp> {
        let dot = self.next_dot();
        let ts = self.clock.tick(wall_ms);
        let delta = self.tags.prepare_add(tag.to_vec(), dot);
        self.commit_local_op(CausalOp {
            dot,
            ts,
            kind: CausalOpKind::SetDelta(delta),
        })
    }

    pub fn remove_tag(&mut self, tag: &[u8], wall_ms: u64) -> io::Result<CausalOp> {
        let dot = self.next_dot();
        let ts = self.clock.tick(wall_ms);
        let delta = self.tags.prepare_remove(&tag.to_vec());
        self.commit_local_op(CausalOp {
            dot,
            ts,
            kind: CausalOpKind::SetDelta(delta),
        })
    }

    pub fn insert_char(&mut self, idx: usize, ch: char, wall_ms: u64) -> io::Result<CausalOp> {
        let dot = self.next_dot();
        let ts = self.clock.tick(wall_ms);
        let wire_op = match self.text.prepare_insert(idx, dot, ch) {
            crate::sequence::SeqOp::Insert {
                id,
                value,
                left_origin,
                right_origin,
            } => crate::sequence::SeqOp::Insert {
                id,
                value: value as u32,
                left_origin,
                right_origin,
            },
            crate::sequence::SeqOp::Delete { target } => {
                crate::sequence::SeqOp::Delete { target }
            }
        };
        self.commit_local_op(CausalOp {
            dot,
            ts,
            kind: CausalOpKind::SeqOp(wire_op),
        })
    }

    pub fn delete_char(&mut self, idx: usize, wall_ms: u64) -> io::Result<Option<CausalOp>> {
        let Some(seq_op) = self.text.prepare_delete(idx) else {
            return Ok(None);
        };
        let wire_op = match seq_op {
            crate::sequence::SeqOp::Delete { target } => {
                crate::sequence::SeqOp::Delete { target }
            }
            crate::sequence::SeqOp::Insert {
                id,
                value,
                left_origin,
                right_origin,
            } => crate::sequence::SeqOp::Insert {
                id,
                value: value as u32,
                left_origin,
                right_origin,
            },
        };
        let dot = self.next_dot();
        let ts = self.clock.tick(wall_ms);
        let op = self.commit_local_op(CausalOp {
            dot,
            ts,
            kind: CausalOpKind::SeqOp(wire_op),
        })?;
        Ok(Some(op))
    }

    // --- Delta-State Replication Protocol ---

    pub fn create_hello(&self) -> SyncMessage {
        SyncMessage::Hello {
            sender: self.peer_id,
            vv: self.vv.clone(),
        }
    }

    /// Processes an incoming protocol message and returns any response messages to send back.
    pub fn on_message(
        &mut self,
        msg: SyncMessage,
        wall_ms: u64,
    ) -> io::Result<Vec<SyncMessage>> {
        match msg {
            SyncMessage::Hello { sender, vv } => {
                self.peer_frontiers
                    .entry(sender)
                    .or_default()
                    .merge(&vv);

                let missing_ranges = self.vv.missing_for(&vv);
                let mut ops = Vec::new();
                for (peer, start_seq, end_seq) in missing_ranges {
                    for seq in start_seq..=end_seq {
                        if let Some(op) = self.oplog.get(&Dot::new(peer, seq)) {
                            ops.push(op.clone());
                        }
                    }
                }

                let mut replies = Vec::new();
                if !ops.is_empty() {
                    replies.push(SyncMessage::DeltaBatch {
                        sender: self.peer_id,
                        ops,
                    });
                }
                // If the remote peer has ops we haven't seen yet, send our Hello digest too
                if !vv.missing_for(&self.vv).is_empty() {
                    replies.push(self.create_hello());
                }
                Ok(replies)
            }
            SyncMessage::DeltaBatch { sender, ops } => {
                for op in ops {
                    self.integrate_op(op, wall_ms, true)?;
                }
                self.peer_frontiers
                    .entry(sender)
                    .or_default()
                    .merge(&self.vv);

                Ok(vec![SyncMessage::Ack {
                    sender: self.peer_id,
                    vv: self.vv.clone(),
                }])
            }
            SyncMessage::Ack { sender, vv } => {
                self.peer_frontiers
                    .entry(sender)
                    .or_default()
                    .merge(&vv);
                Ok(Vec::new())
            }
        }
    }

    /// Prunes causally stable tombstones across Map, OR-Set, and Sequence CRDTs once
    /// all `all_cluster_peers` have acknowledged the causal frontier.
    pub fn gc_tombstones(&mut self, all_cluster_peers: &[PeerId]) -> VersionVector {
        let mut all_vectors = vec![&self.vv];
        for &p in all_cluster_peers {
            if p != self.peer_id {
                let Some(remote_vv) = self.peer_frontiers.get(&p) else {
                    return VersionVector::new();
                };
                all_vectors.push(remote_vv);
            }
        }

        let stable = VersionVector::stability_frontier(all_cluster_peers, all_vectors.into_iter());
        self.kv.compact_tombstones(&stable);
        self.tags.compact_tombstones(&stable);
        self.text.compact_tombstones(&stable);
        stable
    }
}

pub fn temp_oplog_path(tag: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("meridian_oplog_{tag}_{nanos}.log"))
}