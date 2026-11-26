#[cfg(test)]
mod tests {
    use crate::clock::PeerId;
    use crate::replica::{temp_oplog_path, MeridianReplica};
    use crate::wire::SyncMessage;
    use std::collections::{BTreeSet, VecDeque};
    use std::fs::OpenOptions;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::Duration;

    struct SplitMix64(u64);
    impl SplitMix64 {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
    }

    struct InFlightPacket {
        from: PeerId,
        to: PeerId,
        bytes: Vec<u8>,
    }

    #[test]
    fn five_peer_chaos_partitions_drops_duplicates_and_reordering_converge() {
        let peer_ids: [PeerId; 5] = [1, 2, 3, 4, 5];
        let mut peers: Vec<MeridianReplica> = peer_ids
            .iter()
            .map(|&id| MeridianReplica::new_in_memory(id))
            .collect();

        let mut rng = SplitMix64(0xCAFE_BABE_2026);
        let mut network: VecDeque<InFlightPacket> = VecDeque::new();
        let mut partitioned_links: BTreeSet<(PeerId, PeerId)> = BTreeSet::new();
        let mut wall_ms = 1_000u64;

        for step in 0..600u64 {
            wall_ms += 1 + (rng.next() % 15);

            // Periodically toggle random asymmetric network partitions
            if step % 40 == 0 {
                partitioned_links.clear();
                if step < 480 {
                    for _ in 0..6 {
                        let a = peer_ids[(rng.next() % 5) as usize];
                        let b = peer_ids[(rng.next() % 5) as usize];
                        if a != b {
                            partitioned_links.insert((a, b));
                        }
                    }
                }
            }

            // Perform a random local edit on one of the 5 peers
            let actor_idx = (rng.next() % 5) as usize;
            let actor_id = peer_ids[actor_idx];
            let key = format!("doc:field:{}", rng.next() % 8).into_bytes();
            let val = format!("v-{actor_id}-{step}").into_bytes();
            let tag = format!("tag:{}", rng.next() % 6).into_bytes();

            match rng.next() % 6 {
                0 | 1 => {
                    peers[actor_idx].put(&key, &val, wall_ms).unwrap();
                }
                2 => {
                    peers[actor_idx].delete_key(&key, wall_ms).unwrap();
                }
                3 => {
                    peers[actor_idx].add_tag(&tag, wall_ms).unwrap();
                }
                4 => {
                    peers[actor_idx].remove_tag(&tag, wall_ms).unwrap();
                }
                _ => {
                    let cur_len = peers[actor_idx].text.to_vec().len();
                    if cur_len > 0 && (rng.next() % 4 == 0) {
                        let del_idx = (rng.next() as usize) % cur_len;
                        peers[actor_idx].delete_char(del_idx, wall_ms).unwrap();
                    } else {
                        let ins_idx = if cur_len == 0 {
                            0
                        } else {
                            (rng.next() as usize) % (cur_len + 1)
                        };
                        let ch = char::from(b'a' + ((rng.next() % 26) as u8));
                        peers[actor_idx].insert_char(ins_idx, ch, wall_ms).unwrap();
                    }
                }
            }

            // Periodically initiate gossip Hello frames
            if step % 3 == 0 {
                let dst_idx = (rng.next() % 5) as usize;
                if actor_idx != dst_idx {
                    let hello = peers[actor_idx].create_hello();
                    network.push_back(InFlightPacket {
                        from: actor_id,
                        to: peer_ids[dst_idx],
                        bytes: hello.encode_frame(),
                    });
                }
            }

            // Deliver up to 4 packets out-of-order with 35% drop and 25% duplication
            for _ in 0..4 {
                if network.is_empty() {
                    break;
                }
                let pick = (rng.next() as usize) % network.len();
                let pkt = network.remove(pick).unwrap();

                if partitioned_links.contains(&(pkt.from, pkt.to)) {
                    continue; // Dropped by active network partition
                }
                if rng.next() % 100 < 35 {
                    continue; // Random packet loss
                }
                if rng.next() % 100 < 25 {
                    network.push_back(InFlightPacket {
                        from: pkt.from,
                        to: pkt.to,
                        bytes: pkt.bytes.clone(),
                    });
                }

                let (msg, _) = SyncMessage::decode_frame(&pkt.bytes).unwrap().unwrap();
                let dst_idx = (pkt.to - 1) as usize;
                let replies = peers[dst_idx].on_message(msg, wall_ms).unwrap();
                for reply in replies {
                    network.push_back(InFlightPacket {
                        from: pkt.to,
                        to: pkt.from,
                        bytes: reply.encode_frame(),
                    });
                }
            }
        }

        // Heal all partitions and run full anti-entropy gossip rounds until quiescent
        partitioned_links.clear();
        for _round in 0..6 {
            for i in 0..5 {
                for j in 0..5 {
                    if i != j {
                        let hello = peers[i].create_hello();
                        network.push_back(InFlightPacket {
                            from: peer_ids[i],
                            to: peer_ids[j],
                            bytes: hello.encode_frame(),
                        });
                    }
                }
            }
            while let Some(pkt) = network.pop_front() {
                let (msg, _) = SyncMessage::decode_frame(&pkt.bytes).unwrap().unwrap();
                let dst_idx = (pkt.to - 1) as usize;
                let replies = peers[dst_idx].on_message(msg, wall_ms).unwrap();
                for reply in replies {
                    network.push_back(InFlightPacket {
                        from: pkt.to,
                        to: pkt.from,
                        bytes: reply.encode_frame(),
                    });
                }
            }
        }

        // Strong Eventual Consistency (SEC) invariant: all 5 peers are 100% identical
        let expected_vv = peers[0].version_vector().clone();
        let expected_kv = peers[0].kv.clone();
        let expected_tags = peers[0].tags.clone();
        let expected_text = peers[0].text.to_string_text();

        for p in &peers[1..] {
            assert_eq!(p.version_vector(), &expected_vv);
            assert_eq!(p.kv, expected_kv);
            assert_eq!(p.tags, expected_tags);
            assert_eq!(p.text.to_string_text(), expected_text);
            assert_eq!(p.text.pending_count(), 0);
        }

        // Verify causal tombstone GC reclaims tombstones without altering observable state
        let expected_keys: Vec<Vec<u8>> = expected_kv.keys().into_iter().map(|k| k.to_vec()).collect();
        for p in &mut peers {
            p.gc_tombstones(&peer_ids);
            let actual_keys: Vec<Vec<u8>> = p.kv.keys().into_iter().map(|k| k.to_vec()).collect();
            assert_eq!(actual_keys, expected_keys);
            for k in &expected_keys {
                assert_eq!(p.kv.get(k), expected_kv.get(k));
            }
            assert_eq!(p.tags.elements(), expected_tags.elements());
            assert_eq!(p.text.to_string_text(), expected_text);
        }
    }

    #[test]
    fn persistent_oplog_recovers_after_torn_write_and_syncs_over_raw_tcp() {
        let path_a = temp_oplog_path("tcp_a");
        {
            let mut rep_a = MeridianReplica::open_persistent(1, &path_a).unwrap();
            rep_a.put(b"project", b"meridian", 100).unwrap();
            rep_a.add_tag(b"crdt", 101).unwrap();
            for (i, ch) in "offline-first".chars().enumerate() {
                rep_a.insert_char(i, ch, 102 + i as u64).unwrap();
            }
        }

        // Inject 9 torn/corrupted bytes at the end of Peer A's binary OpLog
        {
            let mut f = OpenOptions::new().append(true).open(&path_a).unwrap();
            f.write_all(&[0xBA, 0xAD, 0xF0, 0x0D, 0x20, 0x00, 0x00, 0x00, 0x99])
                .unwrap();
        }

        // Reopen Peer A and verify intact recovery
        let mut rep_a = MeridianReplica::open_persistent(1, &path_a).unwrap();
        assert_eq!(rep_a.kv.get(b"project"), Some(b"meridian".as_slice()));
        assert_eq!(rep_a.text.to_string_text(), "offline-first");

        // Sync Peer A -> Peer B over a real loopback TCP socket
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server_handle = std::thread::spawn(move || {
            let mut rep_b = MeridianReplica::new_in_memory(2);
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();

            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                let n = stream.read(&mut tmp).unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                while let Some((msg, used)) = SyncMessage::decode_frame(&buf).unwrap() {
                    buf.drain(..used);
                    let replies = rep_b.on_message(msg, 500).unwrap();
                    for r in replies {
                        stream.write_all(&r.encode_frame()).unwrap();
                    }
                    if rep_b.text.to_string_text() == "offline-first" {
                        return rep_b;
                    }
                }
            }
            rep_b
        });

        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        client
            .write_all(&rep_a.create_hello().encode_frame())
            .unwrap();

        let mut cbuf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = client.read(&mut tmp).unwrap();
            if n == 0 {
                break;
            }
            cbuf.extend_from_slice(&tmp[..n]);
            while let Some((msg, used)) = SyncMessage::decode_frame(&cbuf).unwrap() {
                cbuf.drain(..used);
                let replies = rep_a.on_message(msg, 505).unwrap();
                for r in replies {
                    client.write_all(&r.encode_frame()).unwrap();
                }
                if !rep_a.version_vector().missing_for(rep_a.version_vector()).is_empty() {
                    unreachable!();
                }
            }
            if cbuf.is_empty() && rep_a.oplog_len() == 15 {
                break;
            }
        }
        drop(client);

        let rep_b = server_handle.join().unwrap();
        assert_eq!(rep_b.kv.get(b"project"), Some(b"meridian".as_slice()));
        assert!(rep_b.tags.contains(&b"crdt".to_vec()));
        assert_eq!(rep_b.text.to_string_text(), "offline-first");

        let _ = std::fs::remove_file(&path_a);
    }
}