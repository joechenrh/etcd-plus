use super::*;

pub enum MemberChange {
    Add(String),
    Remove(u64),
}

impl Membership {
    pub(super) fn placement(&self, i: usize) -> ShardPlacement {
        ShardPlacement {
            shard: i as u32,
            voters: self.members.iter().map(|p| p.id).collect(),
        }
    }

    pub(super) fn validate(&self, snap: &Snapshot) {
        let voters = &snap.get_metadata().get_conf_state().voters;
        assert_eq!(self.members.len(), voters.len());
        assert!(self.members.iter().all(|p| voters.contains(&p.id)));
    }

    pub(super) fn contains(&self, id: u64) -> bool {
        self.members.iter().any(|p| p.id == id)
    }
}

impl ReconfigIntent {
    pub(super) fn pending_change(&self, current: &Membership) -> Option<ConfChange> {
        let mut cc = ConfChange::default();
        if let Some(peer) = self.members.iter().find(|p| !current.contains(p.id)) {
            cc.node_id = peer.id;
            cc.context = peer.encode_to_vec();
            cc.set_change_type(ConfChangeType::AddNode);
        } else {
            let peer = current
                .members
                .iter()
                .find(|p| !self.members.iter().any(|target| target.id == p.id))?;
            cc.node_id = peer.id;
            cc.set_change_type(ConfChangeType::RemoveNode);
        }
        Some(cc)
    }
}

impl Shard {
    fn topology_without(&self, id: u64, memberships: &[Membership]) -> Topology {
        let mut topo = self.topology.clone().unwrap_or_else(|| Topology {
            version: 0,
            shards: memberships
                .iter()
                .enumerate()
                .map(|(i, m)| m.placement(i))
                .collect(),
        });
        for shard in topo.shards.iter_mut().skip(1) {
            shard.voters.retain(|&v| v != id);
        }
        topo.version += 1;
        topo
    }
}

impl Engine {
    pub fn members(&self) -> Vec<Member> {
        self.memberships.read().unwrap()[0]
            .members
            .iter()
            .map(|p| {
                let client = self.cfg.clients.get(&p.id).unwrap_or(&p.client);
                Member {
                    id: p.id,
                    name: p.id.to_string(),
                    peer_urls: vec![format!("{}://{}", self.cfg.peer_tls.scheme(), p.peer)],
                    client_urls: if client.is_empty() {
                        vec![]
                    } else {
                        vec![format!("{}://{}", self.cfg.client_tls.scheme(), client)]
                    },
                    is_learner: false,
                }
            })
            .collect()
    }

    pub(super) fn managed_shards(&self) -> usize {
        if self.cfg.replication_factor == 0 {
            self.cfg.shards
        } else {
            1
        }
    }

    pub async fn change_member(&self, change: MemberChange) -> Result<u64, Error> {
        let guard = self.changes.lock().await;
        let removing = matches!(change, MemberChange::Remove(_));
        let (id, intent, topology) = {
            let state = self.states[0].read().unwrap();
            let memberships = self.memberships.read().unwrap();
            if self.cfg.replication_factor > 0 && self.cfg.shards > 1 {
                let topology = state.topology.as_ref().ok_or_else(unavailable)?;
                if let MemberChange::Remove(id) = change {
                    if let Some(placement) = topology
                        .shards
                        .iter()
                        .skip(1)
                        .find(|p| p.voters.contains(&id))
                    {
                        let i = placement.shard;
                        return Err((
                            status::FAILED_PRECONDITION,
                            format!("member {id} still hosts data shard {i}; rebalance first"),
                        ));
                    }
                }
            }
            let first = &memberships[0];
            if first.members.is_empty() {
                return Err(unavailable());
            }
            if let Some(old) = &state.intent {
                if memberships[..self.managed_shards()]
                    .iter()
                    .any(|m| old.pending_change(m).is_some())
                {
                    return Err(unavailable());
                }
            }
            let mut members = first.members.clone();
            let id = match change {
                MemberChange::Add(peer) => {
                    if members.iter().any(|p| p.peer == peer) {
                        return Err((status::ALREADY_EXISTS, "peer already exists".into()));
                    }
                    let id = first.max_id + 1;
                    if id > 65535 {
                        return Err((status::RESOURCE_EXHAUSTED, "member IDs exhausted".into()));
                    }
                    let client = self.cfg.clients.get(&id).cloned().unwrap_or_default();
                    members.push(PeerInfo { id, peer, client });
                    id
                }
                MemberChange::Remove(id) => {
                    if !first.contains(id) {
                        return Err((status::NOT_FOUND, "unknown member".into()));
                    }
                    if members.len() == 1 {
                        return Err(invalid("cannot remove last voter"));
                    }
                    members.retain(|p| p.id != id);
                    id
                }
            };
            let topology = if removing && self.cfg.replication_factor == 0 && self.cfg.shards > 1 {
                Some(state.topology_without(id, &memberships))
            } else {
                None
            };
            (
                id,
                ReconfigIntent {
                    version: state.intent.as_ref().map_or(1, |old| old.version + 1),
                    members,
                },
                topology,
            )
        };
        self.call(
            0,
            Command {
                topology,
                intent: Some(intent.clone()),
                ..Default::default()
            },
            false,
        )
        .await?;
        drop(guard);
        timeout(Duration::from_secs(30), async {
            while self.memberships.read().unwrap()[..self.managed_shards()]
                .iter()
                .any(|m| intent.pending_change(m).is_some())
            {
                sleep(Duration::from_millis(20)).await;
            }
            id
        })
        .await
        .map_err(|_| unavailable())
    }

    pub async fn rebalance(
        &self,
        shard: usize,
        from: u64,
        to: u64,
    ) -> Result<(u64, Vec<u64>), Error> {
        if shard == 0 || shard >= self.cfg.shards || from == to || self.cfg.replication_factor == 0
        {
            return Err(invalid("invalid shard migration"));
        }
        let _guard = self.changes.lock().await;
        if !self.memberships.read().unwrap()[0].contains(to) {
            return Err(invalid("unknown target"));
        }
        let mut topology = self.states[0]
            .read()
            .unwrap()
            .topology
            .clone()
            .ok_or_else(unavailable)?;
        let placement = &mut topology.shards[shard];
        if placement.voters.contains(&to) {
            return Err(invalid("target already hosts shard"));
        }
        let source = placement
            .voters
            .iter_mut()
            .find(|id| **id == from)
            .ok_or_else(|| invalid("source does not host shard"))?;
        *source = to;
        let target = placement.clone();
        topology.version += 1;
        let version = topology.version;
        self.call(
            0,
            Command {
                topology: Some(topology),
                ..Default::default()
            },
            false,
        )
        .await?;
        timeout(Duration::from_secs(15), async {
            loop {
                match self.reconcile_placement(&target).await {
                    Ok(true) => return Ok((version, target.voters)),
                    Ok(false) | Err((status::UNAVAILABLE, _)) => {
                        sleep(Duration::from_millis(20)).await
                    }
                    Err(err) => return Err(err),
                }
            }
        })
        .await
        .map_err(|_| unavailable())?
    }

    async fn reconcile_placement(&self, target: &ShardPlacement) -> Result<bool, Error> {
        let cmd = Command {
            placement: Some(target.clone()),
            ..Default::default()
        };
        let result = self.call(target.shard as usize, cmd, false).await?;
        // A configuration proposal acknowledges only one step. A leader
        // that already matches the placement returns its voter list.
        Ok(!result.is_empty())
    }

    async fn shard_membership(&self, target: &ShardPlacement) -> Option<Vec<u64>> {
        for &id in &target.voters {
            if let Ok(bytes) = self
                .remote(
                    id,
                    PacketKind::ShardMembership,
                    target.shard as usize,
                    vec![],
                )
                .await
            {
                let actual = ShardPlacement::decode(bytes.as_slice()).ok()?;
                if actual.shard == target.shard && actual.voters.contains(&id) {
                    return Some(actual.voters);
                }
            }
        }
        None
    }

    pub(super) async fn retire_removed_shards(&self) {
        let candidates: Vec<_> = {
            let state = self.states[0].read().unwrap();
            let Some(topology) = &state.topology else {
                return;
            };
            topology
                .shards
                .iter()
                .skip(1)
                .filter(|p| {
                    self.is_local_shard(p.shard as usize) && !p.voters.contains(&self.cfg.id)
                })
                .cloned()
                .collect()
        };
        for target in candidates {
            // Placement changes before RemoveNode commits. Only the current
            // shard leader can confirm that this replica is no longer a voter.
            if self
                .shard_membership(&target)
                .await
                .is_some_and(|actual| !actual.contains(&self.cfg.id))
            {
                self.send(target.shard as usize, Input::Retire);
            }
        }
    }

    pub(super) async fn reconcile(&self) {
        let _guard = self.changes.lock().await;
        let topology = {
            let state = self.states[0].read().unwrap();
            if !self.lease_states[0].is_ready(self.now_ns()) {
                return;
            }
            let old = state.topology.as_ref();
            let memberships = self.memberships.read().unwrap();
            let managed = self.managed_shards();
            let changed = old.is_none_or(|t| {
                memberships[..managed]
                    .iter()
                    .zip(&t.shards)
                    .any(|(m, p)| m.members.iter().map(|p| p.id).ne(p.voters.iter().copied()))
            });
            // Publishing intermediate memberships can reintroduce a voter pending removal.
            let pending = state.intent.as_ref().is_some_and(|intent| {
                memberships[..managed]
                    .iter()
                    .any(|m| intent.pending_change(m).is_some())
            });
            (changed && !pending).then(|| Topology {
                version: old.map_or(1, |t| t.version + 1),
                shards: memberships
                    .iter()
                    .enumerate()
                    .map(|(i, m)| match old {
                        Some(t) if i >= managed => t.shards[i].clone(),
                        _ => m.placement(i),
                    })
                    .collect(),
            })
        };
        if let Some(topology) = topology {
            let cmd = Command {
                topology: Some(topology),
                ..Default::default()
            };
            if self.call(0, cmd, false).await.is_err() {
                return;
            }
        }
        if self.cfg.replication_factor > 0 {
            let current = self.states[0].read().unwrap().topology.clone();
            if let Some(t) = current {
                for target in t.shards.iter().skip(1) {
                    if !self.lease_states[0].is_ready(self.now_ns()) {
                        return;
                    }
                    let _ = self.reconcile_placement(target).await;
                }
            }
        }
        for i in 0..self.managed_shards() {
            let change = {
                let state = self.states[0].read().unwrap();
                if !self.lease_states[0].is_ready(self.now_ns()) {
                    return;
                }
                let Some(intent) = &state.intent else { return };
                intent.pending_change(&self.memberships.read().unwrap()[i])
            };
            if let Some(change) = change {
                let cmd = Command {
                    change: Some(change),
                    ..Default::default()
                };
                if self.call(i, cmd, false).await.is_err() {
                    return;
                }
            }
        }
    }

    pub(super) fn is_local_shard(&self, i: usize) -> bool {
        self.local[i].load(Ordering::Relaxed)
    }

    pub(super) fn shard_voters(&self, i: usize) -> Vec<u64> {
        if let Some(p) = self.states[0]
            .read()
            .unwrap()
            .topology
            .as_ref()
            .and_then(|t| t.shards.get(i))
        {
            return p.voters.clone();
        }
        self.memberships.read().unwrap()[i].placement(i).voters
    }

    pub fn topology_json(&self) -> String {
        let state = self.states[0].read().unwrap();
        let topology = state.topology.clone().unwrap_or_else(|| Topology {
            version: 0,
            shards: self
                .memberships
                .read()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(i, m)| m.placement(i))
                .collect(),
        });
        let version = topology.version;
        let shards = topology
            .shards
            .into_iter()
            .map(|ShardPlacement { shard, voters }| {
                let leader = self.leaders[shard as usize].load(Ordering::Relaxed);
                format!(r#"{{"shard":{shard},"voters":{voters:?},"leader":{leader}}}"#)
            })
            .collect::<Vec<_>>()
            .join(",");
        format!(r#"{{"version":{version},"shards":[{shards}]}}"#)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{keep_alive, node_config, start_cluster};
    use super::*;
    #[tokio::test]
    async fn sparse_removal_requires_rebalancing_first() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.peers.insert(2, "127.0.0.1:2".into());
        cfg.shards = 3;
        cfg.replication_factor = 1;
        let (e, _workers) = Engine::recover(Arc::new(cfg), 1).await;
        assert_eq!(
            e.change_member(MemberChange::Remove(2)).await,
            Err(unavailable())
        );
        e.states[0].write().unwrap().topology = Some(Topology {
            version: 1,
            shards: e
                .memberships
                .read()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(i, m)| m.placement(i))
                .collect(),
        });
        assert_eq!(
            e.change_member(MemberChange::Remove(2)).await,
            Err((
                status::FAILED_PRECONDITION,
                "member 2 still hosts data shard 2; rebalance first".into()
            ))
        );
    }

    #[tokio::test]
    async fn membership_waits_for_commit_hard_state() {
        check_membership_commit(false).await;
    }

    #[tokio::test]
    async fn membership_committed_before_append_ack_waits_for_sync() {
        check_membership_commit(true).await;
    }

    async fn check_membership_commit(commit_before_ack: bool) {
        async fn acknowledge(e: &Arc<Engine>, g: &mut Group, rx: &mut Rx<(usize, Input)>) {
            let Some((0, Input::Persisted(number))) =
                timeout(Duration::from_secs(3), rx.recv()).await.unwrap()
            else {
                panic!("expected WAL completion")
            };
            g.persisted(e, number).await;
        }

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.peers.insert(2, "127.0.0.1:2".into());
        let (e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (mut groups, mut rx) = workers.pop().unwrap();
        let mut change = ConfChange {
            node_id: 2,
            ..Default::default()
        };
        change.set_change_type(ConfChangeType::RemoveNode);
        let mut entry = Entry {
            index: 1,
            term: 1,
            data: change.encode_to_vec(),
            ..Default::default()
        };
        entry.set_entry_type(EntryType::EntryConfChange);
        let mut append = Message {
            from: 2,
            to: 1,
            term: 1,
            entries: vec![entry],
            ..Default::default()
        };
        append.set_msg_type(MessageType::MsgAppend);
        groups[0].step(&e, append);
        flush(&e, &mut groups).await;
        let seq = groups[0].seq;
        if !commit_before_ack {
            acknowledge(&e, &mut groups[0], &mut rx).await;
        }

        let mut heartbeat = Message {
            from: 2,
            to: 1,
            term: 1,
            commit: 1,
            ..Default::default()
        };
        heartbeat.set_msg_type(MessageType::MsgHeartbeat);
        groups[0].step(&e, heartbeat);
        flush(&e, &mut groups).await;
        assert_eq!(
            groups[0]
                .node
                .store()
                .initial_state()
                .unwrap()
                .hard_state
                .commit,
            1
        );
        if commit_before_ack {
            assert_eq!(groups[0].seq, seq + 1);
            assert_eq!(groups[0].persisting.len(), 2);
            acknowledge(&e, &mut groups[0], &mut rx).await;
            flush(&e, &mut groups).await;
        }
        assert_eq!(groups[0].seq, seq + 1);
        assert!(groups[0].membership.contains(2));
        assert_eq!(groups[0].applied, 0);
        acknowledge(&e, &mut groups[0], &mut rx).await;
        assert!(!groups[0].membership.contains(2));
        assert_eq!(groups[0].applied, 1);
    }

    #[tokio::test]
    async fn sparse_watch_requires_local_shards() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.peers.insert(2, "127.0.0.1:2".into());
        cfg.id = 2;
        cfg.shards = 2;
        cfg.replication_factor = 1;
        let (e, _workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (tx, mut rx) = Sink::channel();
        let req = WatchCreateRequest {
            key: b"/keyspaces/tidb/17/value".to_vec(),
            ..Default::default()
        };
        assert_eq!(
            e.watch_create(req, tx.clone()).await.unwrap_err().0,
            status::UNAVAILABLE
        );
        let cross = WatchCreateRequest {
            key: ROOT.to_vec(),
            range_end: vec![0],
            ..Default::default()
        };
        assert_eq!(
            e.watch_create(cross, tx).await.unwrap_err().0,
            status::UNIMPLEMENTED
        );
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn sparse_watch_rejects_cross_shard_even_with_all_shards_local() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.shards = 2;
        cfg.replication_factor = 1;
        let (e, _workers) = Engine::recover(Arc::new(cfg), 1).await;
        assert!(e.is_local_shard(0) && e.is_local_shard(1));
        let (tx, _rx) = Sink::channel();
        let req = WatchCreateRequest {
            key: ROOT.to_vec(),
            range_end: vec![0],
            ..Default::default()
        };
        assert_eq!(
            e.watch_create(req, tx).await.unwrap_err().0,
            status::UNIMPLEMENTED
        );
    }

    #[tokio::test]
    async fn sparse_rebalance_reconciles_interrupted_move() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = start_cluster(dir.path(), &mut Default::default(), 16, 6, 3).await;
        timeout(Duration::from_secs(15), async {
            while nodes.iter().any(|e| {
                e.states[0].read().unwrap().topology.is_none()
                    || (e.is_local_shard(1) && e.leaders[1].load(Ordering::Relaxed) == 0)
            }) {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap();
        let admin = &nodes[5];
        let leader = nodes[0].leaders[1].load(Ordering::Relaxed);
        let follower = leader % 3 + 1;
        let key = b"/keyspaces/tidb/17/value".to_vec();
        admin
            .execute(RequestOp {
                request_put: Some(PutRequest {
                    key: key.clone(),
                    value: vec![42],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut topology = admin.states[0].read().unwrap().topology.clone().unwrap();
        topology.version += 1;
        topology.shards[1].voters[follower as usize - 1] = 4;
        let source = &nodes[follower as usize - 1];
        let target = topology.shards[1].clone();
        let actual_voters = async || {
            timeout(Duration::from_secs(3), async {
                loop {
                    if let Some(voters) = source.shard_membership(&target).await {
                        return voters;
                    }
                    sleep(TICK).await;
                }
            })
            .await
            .unwrap()
        };
        assert!(actual_voters().await.contains(&follower));
        admin
            .call(
                0,
                Command {
                    topology: Some(topology),
                    ..Default::default()
                },
                false,
            )
            .await
            .unwrap();
        timeout(Duration::from_secs(12), async {
            while source.is_local_shard(1) || !nodes[3].memberships.read().unwrap()[1].contains(4) {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap();
        assert!(!actual_voters().await.contains(&follower));
        let get = RequestOp {
            request_range: Some(RangeRequest {
                key: key.clone(),
                serializable: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        for e in [source, &nodes[3]] {
            let data = e.execute(get.clone()).await.unwrap();
            assert_eq!(
                RangeResponse::decode(data.as_slice()).unwrap().kvs[0].value,
                [42]
            );
        }
        let (tx, mut rx) = Sink::channel();
        let req = WatchCreateRequest {
            key,
            watch_id: 42,
            ..Default::default()
        };
        let retiring = &nodes[leader as usize - 1];
        assert_eq!(retiring.watch_create(req, tx).await.unwrap(), [1]);
        let decode = |delivery: Delivery| {
            let mut buf = bytes::BytesMut::new();
            delivery.encode_into(&mut buf);
            WatchResponse::decode(decode_frame(&mut buf, 8 << 20).unwrap().unwrap()).unwrap()
        };
        assert!(decode(rx.try_recv().unwrap()).created);
        admin.rebalance(1, leader, 5).await.unwrap();
        let canceled = decode(
            timeout(Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap(),
        );
        assert!(canceled.canceled);
        assert_eq!(canceled.watch_id, 42);
        assert_eq!(canceled.cancel_reason, "shard relocated");
        assert!(!nodes[leader as usize - 1].is_local_shard(1));
        assert!(nodes[4].is_local_shard(1));
        admin.rebalance(1, 5, follower).await.unwrap();
        assert!(source.is_local_shard(1));
    }

    #[tokio::test]
    async fn sparse_cluster_routes_all_shards() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = start_cluster(dir.path(), &mut Default::default(), 16, 6, 3).await;
        let first = &nodes[0];
        timeout(Duration::from_secs(15), async {
            while nodes.iter().any(|e| {
                e.states[0].read().unwrap().topology.is_none()
                    || e.peers
                        .read()
                        .unwrap()
                        .values()
                        .any(|p| !*p.connected.borrow())
                    || (0..16)
                        .any(|i| e.is_local_shard(i) && e.leaders[i].load(Ordering::Relaxed) == 0)
            }) {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let mut rows = vec![];
        for i in 0..16 {
            let voters: Vec<u64> = if i == 0 {
                (1..=6).collect()
            } else {
                (0..3).map(|j| ((i - 1 + j) % 6 + 1) as u64).collect()
            };
            for node in &nodes {
                assert_eq!(node.is_local_shard(i), voters.contains(&node.cfg.id));
                assert_eq!(node.shard_voters(i), voters);
            }
            let key = (0..)
                .map(|n| format!("/keyspaces/tidb/{n}/key").into_bytes())
                .find(|k| shard_for_key(k, 16) == i)
                .unwrap();
            let id = first
                .grant(LeaseGrantRequest { id: 0, ttl: 60 })
                .unwrap()
                .id;
            let put = |value| RequestOp {
                request_put: Some(PutRequest {
                    key: key.clone(),
                    value: vec![value],
                    lease: id,
                    ..Default::default()
                }),
                ..Default::default()
            };
            first.execute(put(1)).await.unwrap();
            let leader = first.leaders[i].load(Ordering::Relaxed);
            assert!(voters.contains(&leader));
            assert_eq!(
                nodes[leader as usize - 1].leaders[i].load(Ordering::Relaxed),
                leader
            );
            rows.push(format!(
                r#"{{"shard":{i},"voters":{voters:?},"leader":{leader}}}"#
            ));
            let cas = RequestOp {
                request_txn: Some(TxnRequest {
                    compare: vec![Compare {
                        key: key.clone(),
                        version: 1,
                        ..Default::default()
                    }],
                    success: vec![put(2)],
                    ..Default::default()
                }),
                ..Default::default()
            };
            let data = first.execute(cas).await.unwrap();
            assert!(TxnResponse::decode(data.as_slice()).unwrap().succeeded);
            let get = |serializable| RequestOp {
                request_range: Some(RangeRequest {
                    key: key.clone(),
                    serializable,
                    ..Default::default()
                }),
                ..Default::default()
            };
            for node in [first, &nodes[5]] {
                let data = node.execute(get(false)).await.unwrap();
                assert_eq!(
                    RangeResponse::decode(data.as_slice()).unwrap().kvs[0].value,
                    [2]
                );
            }
            if !first.is_local_shard(i) {
                let data = first.execute(get(true)).await.unwrap();
                assert_eq!(
                    RangeResponse::decode(data.as_slice()).unwrap().kvs[0].value,
                    [2]
                );
            }
            if i == 2 {
                let unbound = first
                    .grant(LeaseGrantRequest { id: 0, ttl: 60 })
                    .unwrap()
                    .id;
                let mut untaken = put(3);
                untaken.request_put.as_mut().unwrap().lease = unbound;
                let txn = RequestOp {
                    request_txn: Some(TxnRequest {
                        success: vec![get(false)],
                        failure: vec![untaken],
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                for client in [first, &nodes[5]] {
                    let data = client.execute(txn.clone()).await.unwrap();
                    assert!(TxnResponse::decode(data.as_slice()).unwrap().succeeded);
                    first.lease(keep_alive(unbound), false).await.unwrap();
                }
                let mut ttl = keep_alive(unbound);
                ttl.renew = false;
                first.lease(ttl, false).await.unwrap();
                assert!(
                    LeaseLeasesResponse::decode(first.list().await.unwrap().as_slice())
                        .unwrap()
                        .leases
                        .iter()
                        .any(|l| l.id == unbound)
                );
                first
                    .execute(RequestOp {
                        request_put: Some(PutRequest {
                            key: b"control".to_vec(),
                            lease: unbound,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let mut lookup = keep_alive(id);
                lookup.lookup.as_mut().unwrap().keys = true;
                let data = first.lease(lookup, false).await.unwrap();
                assert_eq!(
                    LeaseTimeToLiveResponse::decode(data.as_slice())
                        .unwrap()
                        .keys,
                    std::slice::from_ref(&key)
                );
            }
            first.lease(keep_alive(id), false).await.unwrap();
            let data = first.list().await.unwrap();
            assert!(LeaseLeasesResponse::decode(data.as_slice())
                .unwrap()
                .leases
                .iter()
                .any(|l| l.id == id));
            first
                .execute(RequestOp {
                    request_delete_range: Some(DeleteRangeRequest {
                        key: key.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .await
                .unwrap();
            let revoker = if i == 2 {
                &nodes[leader as usize - 1]
            } else {
                first
            };
            revoker
                .lease(
                    Command {
                        revoke: vec![id],
                        ..Default::default()
                    },
                    false,
                )
                .await
                .unwrap();
            if i == 2 {
                timeout(Duration::from_secs(2), async {
                    while nodes.iter().any(|node| node.leases.locate(id).is_some()) {
                        sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                let data = first.list().await.unwrap();
                assert!(!LeaseLeasesResponse::decode(data.as_slice())
                    .unwrap()
                    .leases
                    .iter()
                    .any(|l| l.id == id));
                let mut ttl = keep_alive(id);
                ttl.renew = false;
                for cmd in [ttl, keep_alive(id)] {
                    assert_eq!(
                        first.lease(cmd, false).await.unwrap_err().0,
                        status::NOT_FOUND
                    );
                }
                assert_eq!(
                    first.execute(put(4)).await.unwrap_err().0,
                    status::NOT_FOUND
                );
            }
            let data = first.execute(get(false)).await.unwrap();
            assert!(RangeResponse::decode(data.as_slice())
                .unwrap()
                .kvs
                .is_empty());
        }
        let (mut client, server) = tokio::io::duplex(4096);
        client
            .write_all(b"GET /admin/topology HTTP/1.1\r\n\r\n")
            .await
            .unwrap();
        let mut stream: Socket = Box::new(server);
        crate::admin(first, &mut stream).await.unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert_eq!(
            response.split_once("\r\n\r\n").unwrap().1,
            format!(r#"{{"version":1,"shards":[{}]}}"#, rows.join(","))
        );
    }

    #[tokio::test]
    async fn reconciles_interrupted_membership_change() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = start_cluster(dir.path(), &mut Default::default(), 3, 3, 0).await;
        timeout(Duration::from_secs(15), async {
            let leader = loop {
                if let Some(node) = nodes
                    .iter()
                    .find(|e| e.lease_states[0].is_ready(e.now_ns()))
                {
                    break node;
                }
                sleep(TICK).await;
            };
            let guard = leader.changes.lock().await;
            let mut members = leader.memberships.read().unwrap()[0].members.clone();
            let removed = members.iter().find(|p| p.id != leader.cfg.id).unwrap().id;
            members.retain(|p| p.id != removed);
            let intent = ReconfigIntent {
                version: 1,
                members,
            };
            let topology = leader.states[0]
                .read()
                .unwrap()
                .topology_without(removed, &leader.memberships.read().unwrap());
            let change = intent.pending_change(&leader.memberships.read().unwrap()[0]);
            leader
                .call(
                    0,
                    Command {
                        topology: Some(topology),
                        intent: Some(intent),
                        ..Default::default()
                    },
                    true,
                )
                .await
                .unwrap();
            leader
                .call(
                    0,
                    Command {
                        change,
                        ..Default::default()
                    },
                    true,
                )
                .await
                .unwrap();
            assert!(leader.memberships.read().unwrap()[1].contains(removed));
            drop(guard);
            while nodes.iter().filter(|e| e.cfg.id != removed).any(|e| {
                e.memberships
                    .read()
                    .unwrap()
                    .iter()
                    .any(|m| m.contains(removed))
            }) {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap();
    }
}
