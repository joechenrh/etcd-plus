use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum PacketKind {
    Raft = 0,
    Forward = 1,
    Claim = 2,
    Lease = 3,
    Reply = 4,
    ListLeases = 5,
    ShardMembership = 6,
    FinalizeClaim = 7,
}

impl TryFrom<u8> for PacketKind {
    type Error = ();
    fn try_from(byte: u8) -> Result<Self, Self::Error> {
        match byte {
            0 => Ok(Self::Raft),
            1 => Ok(Self::Forward),
            2 => Ok(Self::Claim),
            3 => Ok(Self::Lease),
            4 => Ok(Self::Reply),
            5 => Ok(Self::ListLeases),
            6 => Ok(Self::ShardMembership),
            7 => Ok(Self::FinalizeClaim),
            _ => Err(()),
        }
    }
}

pub(super) struct Packet {
    data: Vec<u8>,
    pub(super) sent: Option<oneshot::Sender<()>>,
}

pub(super) const FORWARD_TIMEOUT: Duration = Duration::from_secs(3);
pub(super) struct PeerHandle {
    pub(super) connected: watch::Receiver<bool>,
    pub(super) raft_tx: mpsc::Sender<Packet>,
    rpc_tx: mpsc::Sender<Packet>,
    pub(super) inbound: mpsc::Sender<Socket>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for PeerHandle {
    fn drop(&mut self) {
        self.task.abort()
    }
}

pub(super) fn packet(id: u64, kind: PacketKind, shard: usize, data: &[u8]) -> Packet {
    let mut b = Vec::with_capacity(data.len() + 17);
    b.extend(((data.len() + 13) as u32).to_be_bytes());
    b.extend(id.to_be_bytes());
    b.push(kind as u8);
    b.extend((shard as u32).to_be_bytes());
    b.extend(data);
    Packet {
        data: b,
        sent: None,
    }
}

impl Engine {
    pub(super) fn refresh_peers(self: &Arc<Self>) {
        let memberships = self.memberships.read().unwrap();
        let mut addresses = HashMap::new();
        // A removed peer may still be needed by a shard later in the change.
        for m in &memberships[..self.managed_shards()] {
            if m.members.is_empty() {
                addresses.extend(self.cfg.peers.iter().map(|(&id, a)| (id, a)));
            } else if m.contains(self.cfg.id) {
                addresses.extend(m.members.iter().map(|p| (p.id, &p.peer)));
            }
        }
        addresses.remove(&self.cfg.id);
        let mut peers = self.peers.write().unwrap();
        peers.retain(|id, _| addresses.contains_key(id));
        for (id, addr) in addresses {
            peers.entry(id).or_insert_with(|| {
                let (raft_tx, raft_rx) = mpsc::channel(2048);
                let (rpc_tx, rpc_rx) = mpsc::channel(1024);
                let (inbound, accepted) = mpsc::channel(1);
                let (status, connected) = watch::channel(false);
                let task = tokio::spawn(connection(
                    self.clone(),
                    id,
                    addr.clone(),
                    raft_rx,
                    rpc_rx,
                    accepted,
                    status,
                ));
                PeerHandle {
                    connected,
                    raft_tx,
                    rpc_tx,
                    inbound,
                    task,
                }
            });
        }
    }

    pub(super) async fn remote(&self, to: u64, kind: PacketKind, i: usize, data: Vec<u8>) -> Reply {
        self.try_remote(to, kind, i, data).await?
    }

    // An outer error means the peer may already have committed the write.
    pub(super) async fn try_remote(
        &self,
        to: u64,
        kind: PacketKind,
        i: usize,
        data: Vec<u8>,
    ) -> Result<Reply, Error> {
        let (peer, mut connected) = {
            let peers = self.peers.read().unwrap();
            let Some(handle) = peers.get(&to) else {
                return Ok(Err(unavailable()));
            };
            (handle.rpc_tx.clone(), handle.connected.clone())
        };
        if !*connected.borrow_and_update() {
            return Ok(Err(unavailable()));
        }
        let id = self.id();
        // Queueing and waiting for the reply share one deadline. Register the
        // waiter before publishing the packet so a fast reply cannot race it.
        let mut sent = false;
        let request = async {
            let permit = peer.reserve().await.map_err(|_| unavailable())?;
            let (tx, rx) = oneshot::channel();
            {
                // Keep publication on this connection. A disconnect drains its queue.
                let state = connected.borrow();
                if state.has_changed() || !*state {
                    return Err(unavailable());
                }
                self.waiting.lock().unwrap().insert(id, tx);
                permit.send(packet(id, kind, i, &data));
                sent = true;
            }
            rx.await.map_err(|_| unavailable())
        };
        let mut changes = connected.clone();
        let result = tokio::select! {
            result = timeout(FORWARD_TIMEOUT, request) => result.map_err(|_| unavailable()).and_then(|r| r),
            _ = changes.changed() => Err(unavailable()),
        };
        self.waiting.lock().unwrap().remove(&id);
        match result {
            Err(err) if !sent => Ok(Err(err)),
            result => result,
        }
    }
}
async fn connection(
    e: Arc<Engine>,
    id: u64,
    addr: String,
    mut raft_rx: mpsc::Receiver<Packet>,
    mut rpc_rx: mpsc::Receiver<Packet>,
    mut accepted: mpsc::Receiver<Socket>,
    status: watch::Sender<bool>,
) {
    let inbound = id < e.cfg.id;
    let mut replacement = None;
    loop {
        let stream = if let Some(next) = replacement.take() {
            next
        } else if inbound {
            let Some(s) = accepted.recv().await else {
                return;
            };
            s
        } else {
            match timeout(Duration::from_secs(2), async {
                let mut s = e.cfg.peer_tls.connect(&addr).await?;
                s.write_u64(e.cfg.id).await?;
                s.flush().await?;
                Ok::<_, io::Error>(s)
            })
            .await
            {
                Ok(Ok(s)) => s,
                _ => {
                    sleep(Duration::from_millis(100)).await;
                    while raft_rx.try_recv().is_ok() {}
                    while rpc_rx.try_recv().is_ok() {}
                    continue;
                }
            }
        };
        let started = Instant::now();
        let (r, w) = tokio::io::split(stream);
        status.send_replace(true);
        tokio::select! {
            _ = reader(e.clone(), id, r) => {},
            _ = writer(w, &mut raft_rx, &mut rpc_rx) => {},
            Some(next) = accepted.recv(), if inbound => replacement = Some(next),
        }
        status.send_replace(false);
        while raft_rx.try_recv().is_ok() {}
        while rpc_rx.try_recv().is_ok() {}
        if !inbound && started.elapsed() < Duration::from_millis(200) {
            sleep(Duration::from_millis(100)).await;
        }
    }
}

async fn writer(
    mut s: impl tokio::io::AsyncWrite + Unpin,
    raft_rx: &mut mpsc::Receiver<Packet>,
    rpc_rx: &mut mpsc::Receiver<Packet>,
) -> io::Result<()> {
    let mut buf = Vec::new();
    loop {
        let Some(p) = (tokio::select! {
            biased;
            p = raft_rx.recv() => p,
            p = rpc_rx.recv() => p,
            _ = sleep(Duration::from_secs(3)) => {
                s.write_all(&0u32.to_be_bytes()).await?;
                s.flush().await?;
                continue;
            }
        }) else {
            break;
        };
        buf.clear();
        let mut sent = Vec::new();
        sent.extend(p.sent);
        buf.extend(p.data);
        while buf.len() < 1 << 20 {
            if let Ok(p) = raft_rx.try_recv().or_else(|_| rpc_rx.try_recv()) {
                sent.extend(p.sent);
                buf.extend(p.data)
            } else {
                break;
            }
        }
        s.write_all(&buf).await?;
        s.flush().await?;
        for tx in sent {
            let _ = tx.send(());
        }
    }
    Ok(())
}

async fn read_exact_timeout(
    s: &mut tokio::io::BufReader<tokio::io::ReadHalf<Socket>>,
    mut buf: &mut [u8],
    limit: Duration,
) -> io::Result<()> {
    while !buf.is_empty() {
        let n = timeout(limit, s.read(buf)).await??;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buf = &mut buf[n..];
    }
    Ok(())
}

async fn reader(e: Arc<Engine>, peer: u64, s: tokio::io::ReadHalf<Socket>) -> io::Result<()> {
    let mut s = tokio::io::BufReader::with_capacity(64 << 10, s);
    let limit = Duration::from_secs(10);
    loop {
        let mut len = [0; 4];
        read_exact_timeout(&mut s, &mut len, limit).await?;
        let n = u32::from_be_bytes(len) as usize;
        if n == 0 {
            continue;
        }
        if !(13..=128 << 20).contains(&n) {
            return Ok(());
        }
        let mut header = [0; 13];
        read_exact_timeout(&mut s, &mut header, limit).await?;
        let id = u64::from_be_bytes(header[..8].try_into().unwrap());
        let kind = PacketKind::try_from(header[8]);
        let i = u32::from_be_bytes(header[9..].try_into().unwrap()) as usize;
        let mut data = vec![0; n - 13];
        read_exact_timeout(&mut s, &mut data, limit).await?;
        if kind == Ok(PacketKind::Reply) {
            if let Some(tx) = e.waiting.lock().unwrap().remove(&id) {
                let _ = tx.send(if i == 0 {
                    Ok(data)
                } else {
                    Err((i as u8, String::from_utf8_lossy(&data).into()))
                });
            }
            continue;
        }
        if i >= e.cfg.shards {
            return Ok(());
        }
        if kind == Ok(PacketKind::Raft) {
            let m = Message::decode(data.as_slice())?;
            if m.to == e.cfg.id && m.from == peer {
                e.send(i, Input::Raft(Box::new(m)))
            }
            continue;
        }
        let Some(tx) = e.peers.read().unwrap().get(&peer).map(|p| p.rpc_tx.clone()) else {
            return Ok(());
        };
        let e = e.clone();
        tokio::spawn(async move {
            let b = &data[..];
            let r = if kind == Ok(PacketKind::ShardMembership) {
                let memberships = e.memberships.read().unwrap();
                if e.lease_states[i].is_ready(e.now_ns()) {
                    Ok(memberships[i].placement(i).encode_to_vec())
                } else {
                    Err(unavailable())
                }
            } else if kind == Ok(PacketKind::ListLeases) {
                Ok(e.leases.local_leases().encode_to_vec())
            } else if kind == Ok(PacketKind::Claim) && b.len() == 8 {
                e.leases.claim(i64::from_be_bytes(b.try_into().unwrap()), i)
            } else if kind == Ok(PacketKind::FinalizeClaim) && b.len() == 17 && b[16] <= 1 {
                let lease = i64::from_be_bytes(b[..8].try_into().unwrap());
                let generation = u64::from_be_bytes(b[8..16].try_into().unwrap());
                e.finalize_claim(lease, i, generation, b[16] == 1);
                Ok(vec![])
            } else if let Ok(c) = Command::decode(b) {
                match kind {
                    Ok(PacketKind::Forward) => e.call(i, c, true).await,
                    Ok(PacketKind::Lease) if c.lookup.is_some() || !c.revoke.is_empty() => {
                        e.lease(c, true).await
                    }
                    _ => Err(invalid("bad command")),
                }
            } else {
                Err(invalid("bad packet"))
            };
            let (code, out) = match r {
                Ok(b) => (0, b),
                Err((code, msg)) => (code as usize, msg.into_bytes()),
            };
            // A forwarded write may already have committed. A full RPC queue
            // must not silently discard its result during a burst.
            let _ = timeout(
                FORWARD_TIMEOUT,
                tx.send(packet(id, PacketKind::Reply, code, &out)),
            )
            .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{node_config, start_cluster};
    use super::*;

    #[test]
    fn packet_kind_wire_values() {
        use PacketKind::*;
        for (byte, kind) in [
            (0, Raft),
            (1, Forward),
            (2, Claim),
            (3, Lease),
            (4, Reply),
            (5, ListLeases),
            (6, ShardMembership),
            (7, FinalizeClaim),
        ] {
            assert_eq!(packet(0, kind, 0, &[]).data[12], byte);
            assert_eq!(PacketKind::try_from(byte), Ok(kind));
        }
        assert!(PacketKind::try_from(8).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn frame_timeout_resets_on_progress() {
        let (mut tx, rx) = tokio::io::duplex(16);
        let (input, _) = tokio::io::split(Box::new(rx) as Socket);
        let mut reader = tokio::io::BufReader::new(input);
        let limit = Duration::from_secs(10);
        let mut buf = [0; 3];
        let (result, ()) = tokio::join!(read_exact_timeout(&mut reader, &mut buf, limit), async {
            for byte in b"abc" {
                sleep(Duration::from_secs(6)).await;
                tx.write_u8(*byte).await.unwrap();
            }
        });
        result.unwrap();
        assert_eq!(&buf, b"abc");
        tx.write_u8(1).await.unwrap();
        let err = read_exact_timeout(&mut reader, &mut buf, limit)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(buf[0], 1);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_connection_survives_read_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = node_config(dir.path(), "127.0.0.1:1".into());
        let (e, _workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (tx, rx) = tokio::io::duplex(128);
        let (input, _output) = tokio::io::split(Box::new(rx) as Socket);
        let (_raft, mut raft_rx) = mpsc::channel(1);
        let (_rpc, mut rpc_rx) = mpsc::channel(1);
        tokio::select! {
            result = writer(tx, &mut raft_rx, &mut rpc_rx) => panic!("{result:?}"),
            result = reader(e, 2, input) => panic!("{result:?}"),
            _ = sleep(Duration::from_secs(25)) => {}
        }
    }

    #[tokio::test]
    async fn restarted_peer_preempts_stalled_inbound_connection() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.id = 2;
        cfg.peers.insert(2, "127.0.0.1:2".into());
        let (e, _workers) = Engine::recover(Arc::new(cfg), 1).await;
        e.refresh_peers();
        let (inbound, mut connected, tx) = {
            let peers = e.peers.read().unwrap();
            let peer = &peers[&1];
            (
                peer.inbound.clone(),
                peer.connected.clone(),
                peer.raft_tx.clone(),
            )
        };
        timeout(Duration::from_secs(2), async {
            let (mut old, first) = tokio::io::duplex(128);
            inbound.send(Box::new(first)).await.unwrap();
            connected.wait_for(|ready| *ready).await.unwrap();
            let (mut new, second) = tokio::io::duplex(128);
            inbound.send(Box::new(second)).await.unwrap();
            assert_eq!(old.read(&mut [0]).await.unwrap(), 0);
            connected.wait_for(|ready| *ready).await.unwrap();
            let msg = packet(1, PacketKind::Raft, 0, &[]);
            let expected = msg.data.clone();
            tx.send(msg).await.unwrap();
            let mut received = vec![0; expected.len()];
            new.read_exact(&mut received).await.unwrap();
            assert_eq!(received, expected);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn follower_forwards_before_local_quota() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.peers.insert(2, "127.0.0.1:2".into());
        let (e, _workers) = Engine::recover(Arc::new(cfg), 1).await;
        e.leaders[0].store(2, Ordering::Relaxed);
        e.quotas[0]
            .lock()
            .unwrap()
            .insert("1".into(), Arc::new(Semaphore::new(0)));
        let op = RequestOp {
            request_put: Some(PutRequest {
                key: b"/keyspaces/tidb/1/x".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        // The disconnected leader's error must win over the follower's quota.
        assert_eq!(e.execute(op).await, Err(unavailable()));
    }

    #[tokio::test]
    async fn stalled_sync_holds_follower_replies_but_allows_other_shards_to_append() {
        use MessageType::*;
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.shards = 2;
        cfg.peers.insert(2, "127.0.0.1:2".into());
        let (mut e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (disk, mut writes) = mpsc::unbounded_channel();
        let real_disk = std::mem::replace(&mut Arc::get_mut(&mut e).unwrap().disk, disk);
        let (raft_tx, mut replies) = mpsc::channel(8);
        e.peers.write().unwrap().insert(
            2,
            PeerHandle {
                raft_tx,
                connected: watch::channel(true).1,
                rpc_tx: mpsc::channel(1).0,
                inbound: mpsc::channel(1).0,
                task: tokio::spawn(std::future::pending()),
            },
        );
        let (groups, rx) = workers.pop().unwrap();
        let task = tokio::spawn(worker(e.clone(), groups, rx));
        let send = |id, kind| {
            let mut m = Message {
                from: 2,
                to: 1,
                term: 1,
                ..Default::default()
            };
            m.set_msg_type(kind);
            if kind == MsgAppend {
                m.entries.push(Entry {
                    term: 1,
                    index: 1,
                    ..Default::default()
                });
            }
            e.send(id, Input::Raft(Box::new(m)));
        };
        timeout(Duration::from_secs(3), async {
            send(0, MsgAppend);
            let first = writes.recv().await.unwrap();
            send(0, MsgHeartbeat);
            send(1, MsgAppend);
            let second = writes.recv().await.unwrap();
            assert!(matches!(&second, Write::Batch(d) if d.records[0].0 == 1));
            assert!(replies.is_empty());
            real_disk.send(first).unwrap();
            for kind in [MsgAppendResponse, MsgHeartbeatResponse] {
                let packet = replies.recv().await.unwrap();
                assert_eq!(&packet.data[13..17], &0u32.to_be_bytes());
                assert_eq!(
                    Message::decode(&packet.data[17..]).unwrap().get_msg_type(),
                    kind
                );
            }
            assert!(replies.is_empty());
            real_disk.send(second).unwrap();
            let packet = replies.recv().await.unwrap();
            assert_eq!(&packet.data[13..17], &1u32.to_be_bytes());
        })
        .await
        .unwrap();
        task.abort();
    }

    #[tokio::test]
    async fn raft_drains_before_saturated_rpc_queue() {
        let (raft_tx, mut raft_rx) = mpsc::channel(2);
        let (rpc_tx, mut rpc_rx) = mpsc::channel(2);
        for (tx, bytes) in [(&rpc_tx, b"cd"), (&raft_tx, b"ab")] {
            for &byte in bytes {
                tx.try_send(Packet {
                    data: vec![byte],
                    sent: None,
                })
                .unwrap();
            }
        }
        drop(raft_tx);
        drop(rpc_tx);
        let mut out = vec![];
        writer(&mut out, &mut raft_rx, &mut rpc_rx).await.unwrap();
        assert_eq!(out, b"abcd");
    }

    async fn check_range_routing(follower: &Engine) {
        let mut range = RangeRequest {
            key: ROOT.into(),
            range_end: b"/keyspaces/tidb0".into(),
            serializable: true,
            ..Default::default()
        };
        let error = invalid("cross-shard range/delete is unsupported");
        let delete = RequestOp {
            request_delete_range: Some(DeleteRangeRequest {
                key: range.key.clone(),
                range_end: range.range_end.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(follower.execute(delete).await, Err(error.clone()));
        let read = |q| RequestOp {
            request_range: Some(q),
            ..Default::default()
        };
        assert_eq!(follower.execute(read(range.clone())).await, Err(error));
        range.key = b"test".into();
        range.range_end.clear();
        // All forwarding permits are held, so a local read must finish on its first poll.
        tokio::select! {
            biased;
            result = follower.execute(read(range)) => {
                let data = result.unwrap();
                let response = RangeResponse::decode(data.as_slice()).unwrap();
                assert_eq!(response.header.unwrap().revision, 1);
            },
            _ = std::future::ready(()) => panic!("serializable read waited for the leader"),
        }
    }

    #[test]
    fn election_forward_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        let mut peers = std::collections::BTreeMap::new();
        for restart in [false, true] {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(check_cluster(dir.path(), &mut peers, restart));
        }
    }

    async fn check_cluster(
        path: &std::path::Path,
        peers: &mut std::collections::BTreeMap<u64, String>,
        restart: bool,
    ) {
        let engines = start_cluster(path, peers, 1, 3, 0).await;
        let key = b"test".to_vec();
        let read = Command {
            op: Some(RequestOp {
                request_range: Some(RangeRequest {
                    key: key.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let leader = timeout(Duration::from_secs(10), async {
            loop {
                for (i, e) in engines.iter().enumerate() {
                    if e.call(0, read.clone(), true).await.is_ok() {
                        return i;
                    }
                }
                sleep(Duration::from_millis(25)).await
            }
        })
        .await
        .unwrap();
        let follower = &engines[(leader + 1) % 3];
        timeout(Duration::from_secs(5), async {
            while !engines[leader].lease_states[0].is_ready(engines[leader].now_ns()) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(!follower.lease_states[0].is_ready(follower.now_ns()));
        if !restart {
            let peer_id = engines[leader].cfg.id;
            let queue = follower.peers.read().unwrap()[&peer_id].rpc_tx.clone();
            let permits = timeout(FORWARD_TIMEOUT, queue.reserve_many(queue.max_capacity()))
                .await
                .unwrap()
                .unwrap();
            check_range_routing(follower).await;
            let request = follower.remote(peer_id, PacketKind::ListLeases, 0, vec![]);
            tokio::pin!(request);
            tokio::select! {
                biased;
                result = &mut request => panic!("forward returned while queue was full: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            drop(permits);
            request.await.unwrap();

            let write = RequestOp {
                request_put: Some(PutRequest {
                    key,
                    value: b"persist".to_vec(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            follower.execute(write).await.unwrap();
        }
        let data = follower.call(0, read, false).await.unwrap();
        let r = RangeResponse::decode(data.as_slice()).unwrap();
        assert_eq!(r.kvs[0].value, b"persist");
        assert_eq!(r.header.unwrap().revision, 2);

        if restart {
            // Hold every queue slot so the request cannot finish before the
            // disconnect. Node 1 dials node 3, so removing it prevents redial.
            let queue = engines[2].peers.read().unwrap()[&1].rpc_tx.clone();
            let permits = timeout(FORWARD_TIMEOUT, queue.reserve_many(queue.max_capacity()))
                .await
                .unwrap()
                .unwrap();
            let call = engines[2].remote(1, PacketKind::ListLeases, 0, vec![]);
            tokio::pin!(call);
            tokio::select! {
                biased;
                result = &mut call => panic!("unexpected early reply: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            engines[0].peers.write().unwrap().remove(&3);
            let err = timeout(Duration::from_secs(1), call)
                .await
                .expect("queued forward did not wake on disconnect")
                .unwrap_err();
            assert_eq!(err, unavailable());
            drop(permits);
            let retry = engines[2].remote(1, PacketKind::ListLeases, 0, vec![]);
            assert_eq!(
                timeout(Duration::from_secs(1), retry).await.unwrap(),
                Err(unavailable())
            );
        }
    }
}
