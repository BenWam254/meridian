## `meridian`

A dependency-free, **CRDT-based local-first sync engine with a custom binary delta-replication protocol**, implemented from scratch in pure Rust (`std` only, zero external crates).

`meridian` provides the AP / offline-first counterpart to consensus engines: peers execute mutations locally with zero network latency, track causality via Hybrid Logical Clocks and Version Vectors, merge concurrent edits deterministically across maps, sets, and collaborative sequences without interleaving anomalies, persist operations to a crash-safe CRC32C binary OpLog, and synchronize missing causal deltas over custom binary frames.

---

## Table of Contents

- [Architectural Overview](#architectural-overview)
- [Module Map](#module-map)
- [Core CRDTs & Causality Model](#core-crdts--causality-model)
  - [Hybrid Logical Clocks (HLC) & Version Vectors](#hybrid-logical-clocks-hlc--version-vectors)
  - [Causal Observed-Remove Set (`OR-Set`) & LWW Map](#causal-observed-remove-set-or-set--lww-map)
  - [Fugue Causal Tree Sequence CRDT](#fugue-causal-tree-sequence-crdt)
- [Binary Wire Protocol & OpLog Persistence](#binary-wire-protocol--oplog-persistence)
  - [Replication Frame Layout (`MRDN`)](#replication-frame-layout-mrdn)
  - [Append-Only Binary OpLog Recovery](#append-only-binary-oplog-recovery)
- [Verification & Chaos Partition Suite](#verification--chaos-partition-suite)
- [Quickstart](#quickstart)

---

## Architectural Overview

```text
Local Offline Edit (put / delete / add_tag / remove_tag / insert_char / delete_char)
   │
   ├──► 1. Mint causal Dot { peer, seq } + monotonic HybridTimestamp
   ├──► 2. Mutate local CRDT state (CausalLwwMap / OrSet / SequenceCrdt)
   └──► 3. Append CRC32C-framed CausalOp to disk OpLog + advance VersionVector
               │
               ▼
   Anti-Entropy Delta Sync (Custom Binary Framing over TCP / Unreliable Links)
   • Peer A sends Hello { sender, vv } ──► Peer B computes vv_B.missing_for(vv_A)
   • Peer B streams DeltaBatch { sender, ops } ──► Peer A integrates & buffers out-of-order ops
   • Peer A replies Ack { sender, vv } ──► Advances cluster stability frontier for tombstone GC
```
---

## Core Guarantees
- **Zero External Dependencies:** Built strictly on Rust `std` (`std:collections`, `std::fs`, `std::io`, `std::net`). No `serde`, `bincode`, `uuid`, or `tokio` crates.
- **Strong Eventual Consistency (SEC):** Any two replicas that have observed the same set of casual `Dot`s converge to bit-to-bit identical state regardless of message reordering, packet drops, duplicate deliveries, or prolonged network partitions.
- **Non-Interleaving Collaborative Text:** Uses a Fugue-inspired dual origin casual tree (`left_origin`, `right_origin`) so concurrent mulit-character bursts typed by offlinf peers stay contiguous rather than interleaving character-by-character.
- **Casual Tombstone Garnage Collection:** Computes the component-wise minimum `VersionVector` (`stability_frontier`) across all cluster peer to reclaim tombstones once every replca has observed the deletion.

---

## Module Map

| File            | Responsibility           | Key Primitives                                                                                      |
|-----------------|--------------------------|-----------------------------------------------------------------------------------------------------|
| src/clock.rs    | Causality & Frontiers    | PeerId, Dot { peer, seq }, HybridLogicalClock, HybridTimestamp, VersionVector, stability_frontier() |
| src/orset.rs    | Sets & Key-Value Maps    | OrSet<T>, OrSetDelta<T>, CausalLwwMap, MapDelta (Add-Wins + HLC tie-breaking)                       |
| src/sequence.rs | Collaborative Sequences  | SequenceCrdt<T>, SeqNode<T>, SeqOp<T>, Fugue right-origin ordering, out-of-order causal buffering   |
| src/wire.rs     | Binary Replication Codec | Castagnoli crc32c(), LEB128 varints, CausalOp, SyncMessage (Hello, DeltaBatch, Ack)                 |
| src/replica.rs  | Node Engine & Storage    | MeridianReplica, OpLogStore (torn-tail recovery), on_message(), gc_tombstones()                     |
| src/chaos.rs    | Verification Suite       | 5-peer asymmetric partition/drop/duplication/reordering simulator + raw TCP sync & torn-OpLog tests |

---

## Core CRDTs & Causality Model
### Hybrid Logical Clocks (HLC) & Version Vectors

- `HybridTimestamp { physical_ms, logical, peer }`: Combines physical wall time with a monotonic logical counter and tie-breaking `peer` ID. Even if a peer's system clock lags behind by hours, `observe(remote_ts, wall_ms)` advances its clock strictly past every casually preceding event.

- `VersionVector`: Tracks the contiguous sequewnce frontier (`PeerId -> max_seq`) observed from each replica, computing exact missing sequence intervals (`missing_for`) during anti-entropy sync.

### Casual Observed-Remove Set (`OR-Set`) & LWW Map

- **Add-Wins Conflict Resolution:** Every `add_tag` or `put` attaches a fresh `Dot`. A concurrent `remove_tag` or `delete_key` only tombstones the specific `Dot`s observed by that replica at deletion time; so concurrent offline write survive reconciliation.

- **Deterministic Concurrent Updates:** When two peers concurrently write different values to the same key without seeing each other's writes, `CasualLwwMap::get()` resolves the winner deterministically via `HybridTimestamp`.

#### Fugue Casual Tree Sequence CRDT
- Each character insertion records both `left-origin` (immediate visible predecessor) and `right_origin`(immediate visible successor at insertion time).

- Siblings sharing the same `left_origin` sort by `(right_origin_rank ASC, Dot DESC)`, keeping concurrent typing bursts grouped cleanly. 

- Out-of-order `Insert` and `Delete` operations whose parent `Dot`s have not yet arrived are held in `pending_inserts` / `pending_deletes` and drained automatically once their casual dependencies arrive.

---

## Binary Wire Protocol & OpLog Persistence
### Replication Frame Layout (`MRDN`)

0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    Magic Bytes: "MRDN" (4B)                   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   MsgKind     |            Payload Length (u32 LE)            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       ...     |      LEB128-Encoded Payload (N bytes) ...     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    CRC32C Checksum (u32 LE)                   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+

- `MsgKind = 1`: `SyncMessage::Hello { sender, vv }`
- `MsgKind = 2`: `SyncMessage::DeltaBatch { sender, ops }`
- `MsgKind = 3`: `SyncMessage::Ack { sender, vv }`

### Append-Only Binary OpLog Recovery

- Every local and replicated `CasualOp` is persisted to disk as `[CRC32C (4B LE)] [Len (4B LE)] [Encoded CausalOp]` followed by `sync_data()`.
- On startup, `OpLogStore::open` scans sequentially from byte `0` and truncates (`set_len`) any incomplete or CRC-corrupted tail bytes caused by a sudden power cut.

---

## Verification & Chaos Partition Suite

Run `cargo test` to execute all 9 unit, protocol, and chaos-convergence tests:

- `clock::tests`: HLC causal monotonicity under severe wall-clock skew; VersionVector delta computation and cluster stability frontiers.

- `orset::tests`: OR-Set Add-Wins commutativity/idempotency and CausalLwwMap concurrent put vs delete resolution.

- `sequence::tests`: Non-interleaving concurrent offline text bursts ("Hello" + "World") and out-of-order causal dependency buffering.

- `wire::tests`: Multi-frame stream decoding (Hello + DeltaBatch) and single-bit-flip CRC32C rejection.

- `chaos::tests::five_peer_chaos_partitions_drops_duplicates_and_reordering_converge`: Simulates 5 peers executing 600 concurrent map, set, and sequence mutations under rotating asymmetric network partitions, 35% packet loss, 25% packet duplication, and arbitrary message reordering, proving bit-for-bit Strong Eventual Consistency and safe tombstone GC once healed.

- `chaos::tests::persistent_oplog_recovers_after_torn_write_and_syncs_over_raw_tcp`: Injects torn tail bytes into an on-disk OpLog, recovers state, and replicates over a real TcpListener/TcpStream loopback socket.

--- 

## Quickstart

```bash
cargo test
```

```rust
use meridian::replica::MeridianReplica;

fn main() -> std::io::Result<()> {
    let mut peer_a = MeridianReplica::new_in_memory(1);
    let mut peer_b = MeridianReplica::new_in_memory(2);

    // Offline edits on both peers
    peer_a.put(b"status", b"draft", 100)?;
    for (i, ch) in "Hello".chars().enumerate() {
        peer_a.insert_char(i, ch, 101 + i as u64)?;
    }

    peer_b.add_tag(b"local-first", 105)?;
    for (i, ch) in "World".chars().enumerate() {
        peer_b.insert_char(i, ch, 106 + i as u64)?;
    }

    // Exchange delta-state sync messages
    let hello_a = peer_a.create_hello();
    for msg in peer_b.on_message(hello_a, 200)? {
        for reply in peer_a.on_message(msg, 201)? {
            peer_b.on_message(reply, 202)?;
        }
    }

    assert_eq!(peer_a.text.to_string_text(), peer_b.text.to_string_text());
    assert_eq!(peer_a.kv, peer_b.kv);
    assert_eq!(peer_a.tags, peer_b.tags);
    Ok(())
}
```
---

### Push `meridian` to Github

1. Create an empty repository named **`meridian`** on GitHub (`[https://github.com/BenWam254/meridian](https://github.com/BenWam254/meridian)` — leave README, `.gitignore`, and license unchecked).

2. Run these commands inside your `meridian` folder in the VS Code terminal:

```bash
cargo test
git init -b main
git add .
git commit -m "Implement dependency-free CRDT local-first sync engine with HLC, Version Vectors, Fugue sequence CRDT, binary delta protocol, and chaos partition tests"
git branch -M main
git remote add origin https://github.com/BenWam254/meridian.git
git push -u origin main
```
