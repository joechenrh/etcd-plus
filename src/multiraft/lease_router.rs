use super::*;

struct Reservation {
    lease: Lease,
    claim: Option<Claim>,
}

struct Claim {
    shard: usize,
    claimed_at: Instant,
}

enum LeaseRoute {
    Shard(usize),
    Reply(Vec<u8>),
    Remote,
}

/// When both locks are needed, always acquire grants before bound.
pub(super) struct LeaseDirectory {
    grants: Mutex<HashMap<i64, Reservation>>,
    bound: RwLock<HashMap<i64, usize>>,
}

impl LeaseDirectory {
    pub(super) fn new(bound: HashMap<i64, usize>) -> Self {
        Self {
            grants: Mutex::default(),
            bound: RwLock::new(bound),
        }
    }

    fn grant(&self, id: i64, q: LeaseGrantRequest) -> Result<LeaseGrantResponse, Error> {
        if q.id < 0 {
            return Err(invalid("invalid lease id"));
        }
        if q.ttl > 9_000_000_000 {
            return Err(invalid("too large lease TTL"));
        }
        let ttl = q.ttl.max(1);
        let mut g = self.grants.lock().unwrap();
        if g.contains_key(&id) || self.locate(id).is_some() {
            return Err((
                status::ALREADY_EXISTS,
                "etcdserver: lease already exists".into(),
            ));
        }
        g.insert(
            id,
            Reservation {
                lease: Lease::new(ttl),
                claim: None,
            },
        );
        Ok(LeaseGrantResponse {
            id,
            ttl,
            header: header(1),
            ..Default::default()
        })
    }

    pub(super) fn locate(&self, id: i64) -> Option<usize> {
        self.bound.read().unwrap().get(&id).copied()
    }

    pub(super) fn creator(id: i64, local: u64) -> u64 {
        let node = (id as u64) >> 48;
        if node == 0 {
            local
        } else {
            node
        }
    }

    pub(super) fn claim(&self, id: i64, i: usize) -> Reply {
        let mut g = self.grants.lock().unwrap();
        let grant = g.get_mut(&id).ok_or_else(missing)?;
        let l = &grant.lease;
        if let Some(existing) = &mut grant.claim {
            if existing.shard != i {
                return Err(missing());
            }
            existing.claimed_at = Instant::now();
        } else {
            if l.remaining() == 0 {
                return Err(missing());
            }
            grant.claim = Some(Claim {
                shard: i,
                claimed_at: Instant::now(),
            });
        }
        Ok(LeaseGrantRequest { id, ttl: l.ttl }.encode_to_vec())
    }

    fn route(
        &self,
        id: i64,
        c: &Command,
        local: bool,
        is_local: impl Fn(usize) -> bool,
    ) -> Result<LeaseRoute, Error> {
        let mut grants = self.grants.lock().unwrap();
        if let Some(i) = self.locate(id) {
            return Ok(LeaseRoute::Shard(i));
        }
        let Some(grant) = grants.get(&id) else {
            return if local {
                Err(missing())
            } else {
                Ok(LeaseRoute::Remote)
            };
        };
        if let Some(claim) = grant
            .claim
            .as_ref()
            .filter(|claim| !c.renew || !is_local(claim.shard))
        {
            return Ok(LeaseRoute::Shard(claim.shard));
        }
        let lease = &grant.lease;
        if lease.remaining() == 0 {
            return Err(missing());
        }
        if c.lookup.is_none() {
            grants.remove(&id);
            return Ok(LeaseRoute::Reply(
                LeaseRevokeResponse { header: header(1) }.encode_to_vec(),
            ));
        }
        if c.renew {
            lease.extend_deadline()
        }
        Ok(LeaseRoute::Reply(
            LeaseTimeToLiveResponse {
                id,
                ttl: lease.remaining(),
                granted_ttl: lease.ttl,
                header: header(1),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    }

    pub(super) fn local_leases(&self) -> LeaseLeasesResponse {
        let leases = self
            .grants
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(&id, grant)| {
                (grant.claim.is_none() && grant.lease.remaining() > 0).then_some(LeaseStatus { id })
            })
            .chain(
                self.bound
                    .read()
                    .unwrap()
                    .keys()
                    .map(|&id| LeaseStatus { id }),
            )
            .collect();
        LeaseLeasesResponse {
            header: header(1),
            leases,
        }
    }

    pub(super) fn clear_claims(&self, shard: usize) {
        for grant in self.grants.lock().unwrap().values_mut() {
            if grant.claim.as_ref().is_some_and(|c| c.shard == shard) {
                grant.claim = None;
            }
        }
    }

    pub(super) fn expire_claims(&self, is_local: impl Fn(usize) -> bool) {
        self.grants.lock().unwrap().retain(|_, grant| {
            if let Some(c) = grant
                .claim
                .as_ref()
                .filter(|c| c.claimed_at.elapsed() >= FORWARD_TIMEOUT)
            {
                // A sparse creator never applies a remote shard's successful binding.
                if !is_local(c.shard) {
                    return false;
                }
                grant.claim = None;
            }
            grant.lease.remaining() > 0
        })
    }

    pub(super) fn bind_on_apply(&self, shard: usize, state: &Shard, c: &Command) {
        if !c.grants.is_empty() || !c.revoke.is_empty() {
            let mut g = self.grants.lock().unwrap();
            let mut bound = self.bound.write().unwrap();
            for grant in &c.grants {
                if state.leases.contains_key(&grant.id) {
                    bound.insert(grant.id, shard);
                    g.remove(&grant.id);
                } else if let Some(reservation) = g.get_mut(&grant.id) {
                    reservation.claim = None
                }
            }
            for id in &c.revoke {
                if !state.leases.contains_key(id) {
                    bound.remove(id);
                }
            }
        }
    }

    pub(super) fn remove_revoked(&self, id: i64) {
        self.grants.lock().unwrap().remove(&id);
    }

    pub(super) fn replace_shard_leases(&self, shard: usize, state: &mut Shard, image: Image) {
        let mut grants = self.grants.lock().unwrap();
        let mut bound = self.bound.write().unwrap();
        for id in state.leases.keys() {
            bound.remove(id);
        }
        let dropped_cold = state.restore(image);
        metrics::COLD_KEYSPACES.fetch_sub(dropped_cold, Ordering::Relaxed);
        for id in state.leases.keys() {
            grants.remove(id);
        }
        bound.extend(state.leases.keys().map(|&id| (id, shard)));
    }

    pub(super) fn unbind_shard(&self, i: usize) {
        self.bound.write().unwrap().retain(|_, shard| *shard != i);
    }
}

impl Engine {
    pub(super) async fn claim_lease(&self, id: i64, shard: usize) -> (u64, Reply) {
        let creator = LeaseDirectory::creator(id, self.cfg.id);
        let claim = |node| self.remote(node, PacketKind::Claim, shard, id.to_be_bytes().to_vec());
        if creator != self.cfg.id {
            return (creator, claim(creator).await);
        }
        let mut result = self.leases.claim(id, shard);
        if (id as u64) >> 48 == 0 && matches!(result, Err((status::NOT_FOUND, _))) {
            let peers: Vec<_> = self.peers.read().unwrap().keys().copied().collect();
            for peer in peers {
                match claim(peer).await {
                    Ok(data) => return (peer, Ok(data)),
                    Err((status::NOT_FOUND, _)) => continue,
                    Err(err) => result = Err(err),
                }
            }
        }
        (creator, result)
    }

    pub(super) fn finalize_claim(&self, id: i64, shard: usize, bound: bool) {
        if bound && self.is_local_shard(shard) {
            return;
        }
        let mut grants = self.leases.grants.lock().unwrap();
        if let Some(grant) = grants
            .get_mut(&id)
            .filter(|g| g.claim.as_ref().is_some_and(|c| c.shard == shard))
        {
            if bound {
                grants.remove(&id);
            } else {
                grant.claim = None;
            }
        }
    }

    pub fn grant(&self, q: LeaseGrantRequest) -> Result<LeaseGrantResponse, Error> {
        let id = if q.id == 0 {
            ((self.cfg.id << 48) | (self.id() & 0xffffffffffff)) as i64
        } else {
            q.id
        };

        self.leases.grant(id, q)
    }

    pub async fn list(&self) -> Reply {
        let mut out = self.leases.local_leases();
        let peers: Vec<_> = self.peers.read().unwrap().keys().copied().collect();
        for peer in peers {
            let data = self.remote(peer, PacketKind::ListLeases, 0, vec![]).await?;
            out.leases.extend(
                LeaseLeasesResponse::decode(data.as_slice())
                    .map_err(|_| unavailable())?
                    .leases,
            )
        }
        out.leases.sort_by_key(|l| l.id);
        out.leases.dedup_by_key(|l| l.id);
        Ok(out.encode_to_vec())
    }

    pub async fn lease(&self, c: Command, local: bool) -> Reply {
        let id = c.lookup.as_ref().map_or_else(|| c.revoke[0], |q| q.id);
        let shard = match self
            .leases
            .route(id, &c, local, |i| self.is_local_shard(i))?
        {
            LeaseRoute::Shard(i) => i,
            LeaseRoute::Reply(data) => return Ok(data),
            LeaseRoute::Remote => {
                let node = LeaseDirectory::creator(id, self.cfg.id);
                // A remote binding can outlive the creator's reservation or a restart.
                let mut peers = vec![];
                if node != self.cfg.id {
                    peers.push(node);
                }
                if self.cfg.replication_factor > 0 || (id as u64) >> 48 == 0 {
                    peers.extend(
                        self.peers
                            .read()
                            .unwrap()
                            .keys()
                            .copied()
                            .filter(|&p| p != node),
                    );
                }
                for peer in peers {
                    match self
                        .remote(peer, PacketKind::Lease, 0, c.encode_to_vec())
                        .await
                    {
                        Err((status::NOT_FOUND, _)) => continue,
                        result => return result,
                    }
                }
                return Err(missing());
            }
        };
        let revoke = c.lookup.is_none();
        let result = self.call(shard, c, false).await;
        if revoke && result.is_ok() {
            self.leases.remove_revoked(id);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{keep_alive, node_config, single_node, start_cluster};
    use super::*;

    #[test]
    fn claim_retries_refresh_only_the_same_shard() {
        let leases = LeaseDirectory::new(HashMap::new());
        let invalid_id = LeaseGrantRequest { id: -1, ttl: 60 };
        assert_eq!(
            leases.grant(-1, invalid_id).unwrap_err().0,
            status::INVALID_ARGUMENT
        );
        let grant = LeaseGrantRequest { id: 7, ttl: 60 };
        leases.grant(7, grant.clone()).unwrap();
        let age_claim = || {
            let mut grants = leases.grants.lock().unwrap();
            let claim = grants.get_mut(&7).unwrap().claim.as_mut().unwrap();
            claim.claimed_at -= FORWARD_TIMEOUT;
        };
        std::thread::scope(|scope| {
            let other = scope.spawn(|| leases.claim(7, 3));
            assert_eq!(leases.claim(7, 3).unwrap(), grant.encode_to_vec());
            assert_eq!(other.join().unwrap().unwrap(), grant.encode_to_vec());
        });
        age_claim();
        assert_eq!(leases.claim(7, 3).unwrap(), grant.encode_to_vec());
        leases.expire_claims(|_| false);
        assert_eq!(leases.claim(7, 0), Err(missing()));
        age_claim();
        leases.expire_claims(|_| false);
        assert!(!leases.grants.lock().unwrap().contains_key(&7));
        assert_eq!(leases.claim(7, 3), Err(missing()));
        leases.grant(7, grant).unwrap();
        leases.claim(7, 3).unwrap();
        age_claim();
        leases.expire_claims(|i| i == 3);
        leases.claim(7, 0).unwrap();
    }

    #[tokio::test]
    async fn local_creator_routes_claim_until_apply() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = node_config(dir.path(), "127.0.0.1:1".into());
        let (e, _) = Engine::recover(Arc::new(cfg), 1).await;
        let grant = LeaseGrantRequest { id: 7, ttl: 60 };
        e.grant(grant.clone()).unwrap();
        e.leases.claim(7, 0).unwrap();
        e.finalize_claim(7, 0, true);
        let lookup = Command {
            lookup: Some(LeaseTimeToLiveRequest { id: 7, keys: false }),
            ..Default::default()
        };
        let route = || e.leases.route(7, &lookup, true, |i| e.is_local_shard(i));
        assert!(matches!(route(), Ok(LeaseRoute::Shard(0))));
        let cmd = Command {
            op: Some(leased_put()),
            grants: vec![grant],
            ..Default::default()
        };
        let mut state = e.states[0].write().unwrap();
        state.apply(&cmd, false, &mut vec![]).unwrap();
        e.leases.bind_on_apply(0, &state, &cmd);
        assert_eq!(e.leases.locate(7), Some(0));
        assert!(!e.leases.grants.lock().unwrap().contains_key(&7));
        assert!(matches!(route(), Ok(LeaseRoute::Shard(0))));
    }

    fn leased_put() -> RequestOp {
        RequestOp {
            request_put: Some(PutRequest {
                key: b"/keyspaces/tidb/1/key".into(),
                lease: 7,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn revoke() -> Command {
        Command {
            revoke: vec![7],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn quota_failure_releases_claim_and_early_revoke_preserves_it() {
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), None).await;
        e.grant(LeaseGrantRequest { id: 7, ttl: 60 }).unwrap();
        e.quotas[0]
            .lock()
            .unwrap()
            .insert(Arc::from("1"), Arc::new(Semaphore::new(0)));
        assert_eq!(
            e.execute(leased_put()).await.unwrap_err().0,
            status::RESOURCE_EXHAUSTED
        );
        assert!(e.leases.grants.lock().unwrap()[&7].claim.is_none());
        e.quotas[0].lock().unwrap().clear();
        e.leases.claim(7, 0).unwrap();
        assert_eq!(e.lease(revoke(), false).await, Err(missing()));
        assert!(e.leases.grants.lock().unwrap()[&7].claim.is_some());
        e.execute(leased_put()).await.unwrap();
        e.lease(revoke(), false).await.unwrap();
    }

    #[tokio::test]
    async fn explicit_lease_across_full_mesh_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = start_cluster(dir.path(), &mut Default::default(), 1, 2, 0).await;
        timeout(Duration::from_secs(10), async {
            while nodes.iter().any(|e| e.leaders[0].load(Acquire) == 0) {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap();
        nodes[0]
            .grant(LeaseGrantRequest { id: 7, ttl: 60 })
            .unwrap();
        let client = &nodes[1];
        let lookup = Command {
            lookup: Some(LeaseTimeToLiveRequest { id: 7, keys: true }),
            ..Default::default()
        };
        client.lease(lookup.clone(), false).await.unwrap();
        client.execute(leased_put()).await.unwrap();
        let bytes = client.lease(lookup, false).await.unwrap();
        let ttl = LeaseTimeToLiveResponse::decode(bytes.as_slice()).unwrap();
        assert_eq!(ttl.keys, [b"/keyspaces/tidb/1/key".to_vec()]);
        client.lease(revoke(), false).await.unwrap();
        assert_eq!(client.call(0, revoke(), false).await, Err(missing()));
    }

    #[tokio::test]
    async fn unavailable_lease_creator_stops_before_proposal() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = node_config(dir.path(), "127.0.0.1:1".into());
        let (e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (_, inputs) = workers.pop().unwrap();
        let op = RequestOp {
            request_put: Some(PutRequest {
                key: b"key".into(),
                lease: (2 << 48) | 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(e.execute(op).await, Err(unavailable()));
        assert!(inputs.is_empty());
    }

    #[test]
    fn async_snapshot_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        for restart in [false, true] {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(snapshot_round(dir.path(), restart));
        }
    }

    #[tokio::test]
    async fn bound_renewals_do_not_advance_raft() {
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), None).await;
        for id in [7, 8] {
            e.grant(LeaseGrantRequest { id, ttl: 60 }).unwrap();
            e.execute(RequestOp {
                request_put: Some(PutRequest {
                    key: format!("/keyspaces/tidb/1/{id}").into_bytes(),
                    lease: id,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        let before = e.lease_states[0].applied.load(Acquire);
        let renew = |id| e.lease(keep_alive(id), false);
        let (a, b) = tokio::join!(renew(7), renew(8));
        let (tx, rx) = oneshot::channel();
        e.send(0, Input::Call(Box::new(keep_alive(7)), tx));
        rx.await.unwrap().unwrap();
        assert_eq!(e.lease_states[0].applied.load(Acquire), before);
        for (id, r) in [(7, a), (8, b)] {
            let ttl = LeaseTimeToLiveResponse::decode(r.unwrap().as_slice()).unwrap();
            assert_eq!((ttl.id, ttl.ttl), (id, 60));
        }
        e.grant(LeaseGrantRequest { id: 9, ttl: 60 }).unwrap();
        renew(9).await.unwrap();
        for id in [7, 9] {
            e.lease(
                Command {
                    revoke: vec![id],
                    ..Default::default()
                },
                false,
            )
            .await
            .unwrap();
            assert_eq!(renew(id).await, Err(missing()));
        }
    }

    async fn snapshot_round(dir: &std::path::Path, restart: bool) {
        let start = Instant::now();
        let e = single_node(dir, None).await;
        if restart {
            assert!(start.elapsed() >= TICK * ELECTION_TICKS as u32);
        }
        let key = b"/keyspaces/tidb/1/test".to_vec();
        if !restart {
            let id = e.grant(LeaseGrantRequest { id: 7, ttl: 60 }).unwrap().id;
            e.leases.claim(id, 0).unwrap();
            assert_eq!(e.leases.claim(id, 1), Err(missing()));
            e.leases
                .grants
                .lock()
                .unwrap()
                .get_mut(&id)
                .unwrap()
                .claim
                .as_mut()
                .unwrap()
                .claimed_at -= FORWARD_TIMEOUT;
            timeout(Duration::from_secs(1), async {
                while e.leases.local_leases().leases.is_empty() {
                    sleep(Duration::from_millis(10)).await
                }
            })
            .await
            .unwrap();
            let put = RequestOp {
                request_put: Some(PutRequest {
                    key: key.clone(),
                    lease: id,
                    ..Default::default()
                }),
                ..Default::default()
            };
            e.execute(put.clone()).await.unwrap();
            let mut replies = vec![];
            for _ in 0..5000 {
                let (tx, rx) = oneshot::channel();
                e.send(
                    0,
                    Input::Call(
                        Box::new(Command {
                            op: Some(put.clone()),
                            ..Default::default()
                        }),
                        tx,
                    ),
                );
                replies.push(rx);
            }
            for rx in replies {
                rx.await.unwrap().unwrap();
            }
            timeout(Duration::from_secs(10), async {
                while !dir.join("snap/0.snap").exists() {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            e.execute(put).await.unwrap();
        } else {
            assert_eq!(e.leases.locate(7), Some(0));
            let read = RequestOp {
                request_range: Some(RangeRequest {
                    key,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let data = e.execute(read).await.unwrap();
            assert_eq!(
                RangeResponse::decode(data.as_slice()).unwrap().kvs[0].version,
                5002
            );
            e.lease(
                Command {
                    revoke: vec![7],
                    ..Default::default()
                },
                false,
            )
            .await
            .unwrap();
            assert_eq!(e.leases.locate(7), None);
        }
    }
}
