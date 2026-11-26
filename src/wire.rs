use crate::clock::{Dot, HybridTimestamp, PeerId, VersionVector};
use crate::orset::{MapDelta, OrSetDelta};
use crate::sequence::{NodeId, SeqOp};
use std::collections::BTreeSet;
use std::io;

const WIRE_MAGIC: &[u8; 4] = b"MRDN";

const CRC32C_POLY: u32 = 0x82F6_3B78;
const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ CRC32C_POLY
            } else {
                crc >> 1
            };
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc = (crc >> 8) ^ CRC32C_TABLE[((crc ^ u32::from(b)) & 0xFF) as usize];
    }
    !crc
}

pub fn encode_varint(mut v: u64, dst: &mut Vec<u8>) {
    while v >= 0x80 {
        dst.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

pub fn decode_varint(src: &[u8]) -> Option<(u64, usize)> {
    let mut res = 0u64;
    let mut shift = 0u32;
    for (i, &b) in src.iter().enumerate() {
        if shift >= 64 {
            return None;
        }
        let low = u64::from(b & 0x7F);
        if shift == 63 && low > 1 {
            return None;
        }
        res |= low << shift;
        if b & 0x80 == 0 {
            return Some((res, i + 1));
        }
        shift += 7;
    }
    None
}

fn encode_bytes(bytes: &[u8], dst: &mut Vec<u8>) {
    encode_varint(bytes.len() as u64, dst);
    dst.extend_from_slice(bytes);
}

fn decode_bytes(src: &[u8]) -> Option<(&[u8], usize)> {
    let (len, hdr) = decode_varint(src)?;
    let len = usize::try_from(len).ok()?;
    let end = hdr.checked_add(len)?;
    Some((src.get(hdr..end)?, end))
}

fn encode_dot(dot: Dot, dst: &mut Vec<u8>) {
    encode_varint(dot.peer, dst);
    encode_varint(dot.seq, dst);
}

fn decode_dot(src: &[u8]) -> Option<(Dot, usize)> {
    let (peer, n1) = decode_varint(src)?;
    let (seq, n2) = decode_varint(&src[n1..])?;
    Some((Dot::new(peer, seq), n1 + n2))
}

fn encode_node_id(node: NodeId, dst: &mut Vec<u8>) {
    match node {
        None => dst.push(0),
        Some(dot) => {
            dst.push(1);
            encode_dot(dot, dst);
        }
    }
}

fn decode_node_id(src: &[u8]) -> Option<(NodeId, usize)> {
    let (&tag, rest) = src.split_first()?;
    match tag {
        0 => Some((None, 1)),
        1 => {
            let (dot, n) = decode_dot(rest)?;
            Some((Some(dot), 1 + n))
        }
        _ => None,
    }
}

fn encode_hlc(ts: HybridTimestamp, dst: &mut Vec<u8>) {
    encode_varint(ts.physical_ms, dst);
    encode_varint(u64::from(ts.logical), dst);
    encode_varint(ts.peer, dst);
}

fn decode_hlc(src: &[u8]) -> Option<(HybridTimestamp, usize)> {
    let (physical_ms, n1) = decode_varint(src)?;
    let (logical_u64, n2) = decode_varint(&src[n1..])?;
    let (peer, n3) = decode_varint(&src[n1 + n2..])?;
    let logical = u32::try_from(logical_u64).ok()?;
    Some((
        HybridTimestamp {
            physical_ms,
            logical,
            peer,
        },
        n1 + n2 + n3,
    ))
}

fn encode_vv(vv: &VersionVector, dst: &mut Vec<u8>) {
    let entries: Vec<(PeerId, u64)> = vv.iter().collect();
    encode_varint(entries.len() as u64, dst);
    for (peer, seq) in entries {
        encode_varint(peer, dst);
        encode_varint(seq, dst);
    }
}

fn decode_vv(src: &[u8]) -> Option<(VersionVector, usize)> {
    let (count, mut pos) = decode_varint(src)?;
    let mut vv = VersionVector::new();
    for _ in 0..count {
        let (peer, n1) = decode_varint(&src[pos..])?;
        pos += n1;
        let (seq, n2) = decode_varint(&src[pos..])?;
        pos += n2;
        vv.observe(Dot::new(peer, seq));
    }
    Some((vv, pos))
}

/// Unified causal operation replicated across Meridian peers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CausalOp {
    pub dot: Dot,
    pub ts: HybridTimestamp,
    pub kind: CausalOpKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CausalOpKind {
    MapDelta(MapDelta),
    SetDelta(OrSetDelta<Vec<u8>>),
    SeqOp(SeqOp<u32>),
}

impl CausalOp {
    pub fn encode(&self, dst: &mut Vec<u8>) {
        encode_dot(self.dot, dst);
        encode_hlc(self.ts, dst);
        match &self.kind {
            CausalOpKind::MapDelta(delta) => {
                dst.push(1);
                encode_varint(delta.puts.len() as u64, dst);
                for (k, d, ts, v) in &delta.puts {
                    encode_bytes(k, dst);
                    encode_dot(*d, dst);
                    encode_hlc(*ts, dst);
                    encode_bytes(v, dst);
                }
                encode_varint(delta.removed_dots.len() as u64, dst);
                for &d in &delta.removed_dots {
                    encode_dot(d, dst);
                }
            }
            CausalOpKind::SetDelta(delta) => {
                dst.push(2);
                encode_varint(delta.added.len() as u64, dst);
                for (elem, d) in &delta.added {
                    encode_bytes(elem, dst);
                    encode_dot(*d, dst);
                }
                encode_varint(delta.removed.len() as u64, dst);
                for &d in &delta.removed {
                    encode_dot(d, dst);
                }
            }
            CausalOpKind::SeqOp(seq_op) => {
                dst.push(3);
                match seq_op {
                    SeqOp::Insert {
                        id,
                        value,
                        left_origin,
                        right_origin,
                    } => {
                        dst.push(1);
                        encode_dot(*id, dst);
                        encode_varint(u64::from(*value), dst);
                        encode_node_id(*left_origin, dst);
                        encode_node_id(*right_origin, dst);
                    }
                    SeqOp::Delete { target } => {
                        dst.push(2);
                        encode_dot(*target, dst);
                    }
                }
            }
        }
    }

    pub fn decode(src: &[u8]) -> Option<(Self, usize)> {
        let (dot, n1) = decode_dot(src)?;
        let (ts, n2) = decode_hlc(&src[n1..])?;
        let mut pos = n1 + n2;
        let tag = *src.get(pos)?;
        pos += 1;

        let kind = match tag {
            1 => {
                let (put_len, n) = decode_varint(&src[pos..])?;
                pos += n;
                let mut puts = Vec::with_capacity(put_len as usize);
                for _ in 0..put_len {
                    let (k, a) = decode_bytes(&src[pos..])?;
                    pos += a;
                    let (d, b) = decode_dot(&src[pos..])?;
                    pos += b;
                    let (hts, c) = decode_hlc(&src[pos..])?;
                    pos += c;
                    let (v, e) = decode_bytes(&src[pos..])?;
                    pos += e;
                    puts.push((k.to_vec(), d, hts, v.to_vec()));
                }
                let (rem_len, n) = decode_varint(&src[pos..])?;
                pos += n;
                let mut removed_dots = BTreeSet::new();
                for _ in 0..rem_len {
                    let (d, a) = decode_dot(&src[pos..])?;
                    pos += a;
                    removed_dots.insert(d);
                }
                CausalOpKind::MapDelta(MapDelta { puts, removed_dots })
            }
            2 => {
                let (add_len, n) = decode_varint(&src[pos..])?;
                pos += n;
                let mut added = Vec::with_capacity(add_len as usize);
                for _ in 0..add_len {
                    let (elem, a) = decode_bytes(&src[pos..])?;
                    pos += a;
                    let (d, b) = decode_dot(&src[pos..])?;
                    pos += b;
                    added.push((elem.to_vec(), d));
                }
                let (rem_len, n) = decode_varint(&src[pos..])?;
                pos += n;
                let mut removed = BTreeSet::new();
                for _ in 0..rem_len {
                    let (d, a) = decode_dot(&src[pos..])?;
                    pos += a;
                    removed.insert(d);
                }
                CausalOpKind::SetDelta(OrSetDelta { added, removed })
            }
            3 => {
                let sub = *src.get(pos)?;
                pos += 1;
                match sub {
                    1 => {
                        let (id, a) = decode_dot(&src[pos..])?;
                        pos += a;
                        let (val_u64, b) = decode_varint(&src[pos..])?;
                        pos += b;
                        let value = u32::try_from(val_u64).ok()?;
                        let (left_origin, c) = decode_node_id(&src[pos..])?;
                        pos += c;
                        let (right_origin, d) = decode_node_id(&src[pos..])?;
                        pos += d;
                        CausalOpKind::SeqOp(SeqOp::Insert {
                            id,
                            value,
                            left_origin,
                            right_origin,
                        })
                    }
                    2 => {
                        let (target, a) = decode_dot(&src[pos..])?;
                        pos += a;
                        CausalOpKind::SeqOp(SeqOp::Delete { target })
                    }
                    _ => return None,
                }
            }
            _ => return None,
        };

        Some((Self { dot, ts, kind }, pos))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncMessage {
    Hello {
        sender: PeerId,
        vv: VersionVector,
    },
    DeltaBatch {
        sender: PeerId,
        ops: Vec<CausalOp>,
    },
    Ack {
        sender: PeerId,
        vv: VersionVector,
    },
}

impl SyncMessage {
    pub fn encode_frame(&self) -> Vec<u8> {
        let mut payload = Vec::new();
        let kind_byte = match self {
            SyncMessage::Hello { sender, vv } => {
                encode_varint(*sender, &mut payload);
                encode_vv(vv, &mut payload);
                1u8
            }
            SyncMessage::DeltaBatch { sender, ops } => {
                encode_varint(*sender, &mut payload);
                encode_varint(ops.len() as u64, &mut payload);
                for op in ops {
                    op.encode(&mut payload);
                }
                2u8
            }
            SyncMessage::Ack { sender, vv } => {
                encode_varint(*sender, &mut payload);
                encode_vv(vv, &mut payload);
                3u8
            }
        };

        let mut frame = Vec::with_capacity(4 + 1 + 4 + payload.len() + 4);
        frame.extend_from_slice(WIRE_MAGIC);
        frame.push(kind_byte);
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&payload);
        let crc = crc32c(&frame);
        frame.extend_from_slice(&crc.to_le_bytes());
        frame
    }

    pub fn decode_frame(buf: &[u8]) -> io::Result<Option<(Self, usize)>> {
        if buf.len() < 13 {
            return Ok(None);
        }
        if &buf[0..4] != WIRE_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid Meridian wire magic",
            ));
        }
        let kind_byte = buf[4];
        let payload_len = u32::from_le_bytes(buf[5..9].try_into().unwrap()) as usize;
        let total_len = 9 + payload_len + 4;
        if buf.len() < total_len {
            return Ok(None); // Incomplete frame over stream
        }

        let expected_crc =
            u32::from_le_bytes(buf[9 + payload_len..total_len].try_into().unwrap());
        if crc32c(&buf[..9 + payload_len]) != expected_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Meridian frame CRC32C mismatch",
            ));
        }

        let payload = &buf[9..9 + payload_len];
        let (sender, mut pos) = decode_varint(payload).ok_or_else(bad_wire)?;

        let msg = match kind_byte {
            1 => {
                let (vv, n) = decode_vv(&payload[pos..]).ok_or_else(bad_wire)?;
                pos += n;
                SyncMessage::Hello { sender, vv }
            }
            2 => {
                let (count, n) = decode_varint(&payload[pos..]).ok_or_else(bad_wire)?;
                pos += n;
                let mut ops = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    let (op, m) = CausalOp::decode(&payload[pos..]).ok_or_else(bad_wire)?;
                    pos += m;
                    ops.push(op);
                }
                SyncMessage::DeltaBatch { sender, ops }
            }
            3 => {
                let (vv, n) = decode_vv(&payload[pos..]).ok_or_else(bad_wire)?;
                pos += n;
                SyncMessage::Ack { sender, vv }
            }
            _ => return Err(bad_wire()),
        };

        if pos != payload.len() {
            return Err(bad_wire());
        }

        Ok(Some((msg, total_len)))
    }
}

fn bad_wire() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "malformed Meridian payload")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_binary_sync_frames_and_rejects_corruption() {
        let mut vv = VersionVector::new();
        vv.observe(Dot::new(1, 9));
        vv.observe(Dot::new(2, 4));

        let batch = SyncMessage::DeltaBatch {
            sender: 1,
            ops: vec![CausalOp {
                dot: Dot::new(1, 10),
                ts: HybridTimestamp {
                    physical_ms: 1_700_000_000,
                    logical: 3,
                    peer: 1,
                },
                kind: CausalOpKind::SeqOp(SeqOp::Insert {
                    id: Dot::new(1, 10),
                    value: 'Z' as u32,
                    left_origin: Some(Dot::new(1, 9)),
                    right_origin: None,
                }),
            }],
        };

        let mut stream = SyncMessage::Hello { sender: 1, vv }.encode_frame();
        stream.extend_from_slice(&batch.encode_frame());

        let (m1, used1) = SyncMessage::decode_frame(&stream).unwrap().unwrap();
        assert!(matches!(m1, SyncMessage::Hello { sender: 1, .. }));

        let (m2, used2) = SyncMessage::decode_frame(&stream[used1..]).unwrap().unwrap();
        assert_eq!(m2, batch);
        assert_eq!(used1 + used2, stream.len());

        // Flip 1 bit in CRC/payload and confirm rejection
        let mut tampered = batch.encode_frame();
        tampered[10] ^= 0x40;
        assert!(SyncMessage::decode_frame(&tampered).is_err());
    }
}