use super::*;

pub(super) const CLAIM_TIMEOUT: Duration = Duration::from_secs(10);

struct Reservation {
    lease: Lease,
    state: ReservationState,
    next_generation: u64,
}

enum ReservationState {
    Unclaimed,
    Claiming {
        shard: usize,
        claimed_at: Instant,
        inflight: usize,
        generation: u64,
    },
    Bound {
        shard: usize,
    },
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
                state: ReservationState::Unclaimed,
                next_generation: 1,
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

    pub(super) fn claim(&self, id: i64, shard: usize) -> Reply {
        let mut grants = self.grants.lock().unwrap();
        if let Some(bound_shard) = self.locate(id) {
            return if bound_shard == shard {
                Ok(vec![])
            } else {
                Err(missing())
            };
        }
        let grant = grants.get_mut(&id).ok_or_else(missing)?;
        let generation = match &mut grant.state {
            ReservationState::Unclaimed => {
                if grant.lease.remaining() == 0 {
                    return Err(missing());
                }
                let generation = grant.next_generation;
                grant.next_generation += 1;
                grant.state = ReservationState::Claiming {
                    shard,
                    claimed_at: Instant::now(),
                    inflight: 1,
                    generation,
                };
                generation
            }
            ReservationState::Claiming {
                shard: s,
                claimed_at,
                inflight,
                generation,
            } if *s == shard => {
                *claimed_at = Instant::now();
                *inflight += 1;
                *generation
            }
            _ => return Err(missing()),
        };
        let mut response = generation.to_be_bytes().to_vec();
        LeaseGrantRequest {
            id,
            ttl: grant.lease.ttl,
        }
        .encode(&mut response)
        .unwrap();
        Ok(response)
    }

    fn route(&self, id: i64, c: &Command, local: bool) -> Result<LeaseRoute, Error> {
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
        match grant.state {
            ReservationState::Bound { shard } => return Ok(LeaseRoute::Shard(shard)),
            ReservationState::Claiming { .. } if !c.renew => return Err(unavailable()),
            ReservationState::Claiming { .. } | ReservationState::Unclaimed => {}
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
                (matches!(grant.state, ReservationState::Unclaimed) && grant.lease.remaining() > 0)
                    .then_some(LeaseStatus { id })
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

    fn finalize_claim(&self, id: i64, shard: usize, generation: u64, bound: bool, is_local: bool) {
        let mut grants = self.grants.lock().unwrap();
        let Some(grant) = grants.get_mut(&id) else {
            return;
        };
        if let ReservationState::Claiming {
            shard: s,
            generation: g,
            inflight,
            ..
        } = &mut grant.state
        {
            if *s != shard || *g != generation {
                return;
            }
            if !bound {
                *inflight = inflight.saturating_sub(1);
                if *inflight == 0 {
                    grant.state = ReservationState::Unclaimed;
                }
            } else if is_local {
                grant.state = ReservationState::Bound { shard };
            } else {
                grants.remove(&id);
            }
        }
    }

    pub(super) fn expire_claims(&self, is_local: impl Fn(usize) -> bool) {
        self.grants
            .lock()
            .unwrap()
            .retain(|_, grant| match grant.state {
                ReservationState::Bound { shard } => is_local(shard),
                ReservationState::Claiming {
                    shard, claimed_at, ..
                } => {
                    if claimed_at.elapsed() >= CLAIM_TIMEOUT {
                        if !is_local(shard) {
                            return false;
                        }
                        grant.state = ReservationState::Unclaimed;
                    }
                    true
                }
                ReservationState::Unclaimed => grant.lease.remaining() > 0,
            });
    }

    pub(super) fn bind_on_apply(&self, shard: usize, state: &Shard, c: &Command) {
        if !c.grants.is_empty() || !c.revoke.is_empty() {
            let mut g = self.grants.lock().unwrap();
            let mut bound = self.bound.write().unwrap();
            for grant in &c.grants {
                if state.leases.contains_key(&grant.id) {
                    bound.insert(grant.id, shard);
                    g.remove(&grant.id);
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
        grants.retain(|id, g| {
            !state.leases.contains_key(id)
                && !matches!(g.state, ReservationState::Bound { shard: s } if s == shard)
        });
        bound.extend(state.leases.keys().map(|&id| (id, shard)));
    }

    pub(super) fn unbind_shard(&self, i: usize) {
        let mut grants = self.grants.lock().unwrap();
        grants.retain(|_, g| !matches!(g.state, ReservationState::Bound { shard } if shard == i));
        self.bound.write().unwrap().retain(|_, shard| *shard != i);
    }
}

impl Engine {
    async fn probe_lease(
        &self,
        id: i64,
        kind: PacketKind,
        shard: usize,
        data: Vec<u8>,
    ) -> Result<(u64, Vec<u8>), Error> {
        // Explicit IDs can have any prefix, so the creator is only a hint.
        let creator = (id as u64) >> 47;
        let mut preferred = if kind == PacketKind::Claim {
            let leader = self.leaders[shard].load(Ordering::Relaxed);
            let mut voters = self.shard_voters(shard);
            voters.sort_by_key(|&peer| peer != leader);
            voters
        } else {
            Vec::new()
        };
        preferred.retain(|&peer| peer != self.cfg.id);
        if !preferred.contains(&creator) && self.peers.read().unwrap().contains_key(&creator) {
            preferred.push(creator);
        }
        let remaining = std::iter::once_with(|| {
            let probed: HashSet<_> = preferred.iter().copied().collect();
            self.peers
                .read()
                .unwrap()
                .keys()
                .copied()
                .filter(|peer| !probed.contains(peer))
                .collect::<Vec<_>>()
        })
        .flatten();
        let mut err = None;
        for peer in preferred.iter().copied().chain(remaining) {
            match self.remote(peer, kind, shard, data.clone()).await {
                Ok(bytes) => return Ok((peer, bytes)),
                Err((status::NOT_FOUND, _)) => continue,
                Err(e) => {
                    err.get_or_insert(e);
                }
            }
        }
        Err(err.unwrap_or_else(missing))
    }

    pub(super) async fn claim_lease(
        &self,
        id: i64,
        shard: usize,
    ) -> Result<Option<(u64, u64, LeaseGrantRequest)>, Error> {
        let (node, bytes) = match self.leases.claim(id, shard) {
            Ok(bytes) => (self.cfg.id, bytes),
            Err((status::NOT_FOUND, _)) => {
                self.probe_lease(id, PacketKind::Claim, shard, id.to_be_bytes().to_vec())
                    .await?
            }
            Err(err) => return Err(err),
        };
        if bytes.is_empty() {
            return Ok(None);
        }
        let (generation, payload) = bytes.split_first_chunk().ok_or_else(unavailable)?;
        let grant = LeaseGrantRequest::decode(payload).map_err(|_| unavailable())?;
        Ok(Some((node, u64::from_be_bytes(*generation), grant)))
    }

    pub(super) fn finalize_claim(&self, id: i64, shard: usize, generation: u64, bound: bool) {
        self.leases
            .finalize_claim(id, shard, generation, bound, self.is_local_shard(shard));
    }

    pub(super) async fn finish_claim(
        &self,
        node: u64,
        id: i64,
        shard: usize,
        generation: u64,
        bound: bool,
    ) {
        if node == self.cfg.id {
            self.finalize_claim(id, shard, generation, bound);
        } else {
            let mut data = id.to_be_bytes().to_vec();
            data.extend_from_slice(&generation.to_be_bytes());
            data.push(u8::from(bound));
            let _ = self
                .remote(node, PacketKind::FinalizeClaim, shard, data)
                .await;
        }
    }

    pub fn grant(&self, q: LeaseGrantRequest) -> Result<LeaseGrantResponse, Error> {
        let id = if q.id == 0 {
            (((self.cfg.id & 0xffff) << 47) | (self.id() & 0x7fff_ffff_ffff)) as i64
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
        let shard = match self.leases.route(id, &c, local)? {
            LeaseRoute::Shard(i) => i,
            LeaseRoute::Reply(data) => return Ok(data),
            LeaseRoute::Remote => {
                return self
                    .probe_lease(id, PacketKind::Lease, 0, c.encode_to_vec())
                    .await
                    .map(|(_, bytes)| bytes);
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

    fn age_claim(leases: &LeaseDirectory, id: i64) {
        let mut grants = leases.grants.lock().unwrap();
        let ReservationState::Claiming { claimed_at, .. } = &mut grants.get_mut(&id).unwrap().state
        else {
            panic!("expected outstanding claim");
        };
        *claimed_at -= CLAIM_TIMEOUT;
    }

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
        let age_claim = || age_claim(&leases, 7);
        let response = |generation: u64| {
            let mut bytes = generation.to_be_bytes().to_vec();
            bytes.extend(grant.encode_to_vec());
            bytes
        };
        std::thread::scope(|scope| {
            let other = scope.spawn(|| leases.claim(7, 3));
            assert_eq!(leases.claim(7, 3).unwrap(), response(1));
            assert_eq!(other.join().unwrap().unwrap(), response(1));
        });
        assert!(matches!(
            leases.grants.lock().unwrap()[&7].state,
            ReservationState::Claiming { inflight: 2, .. }
        ));
        leases.finalize_claim(7, 3, 1, false, true);
        assert!(matches!(
            leases.grants.lock().unwrap()[&7].state,
            ReservationState::Claiming { inflight: 1, .. }
        ));
        assert_eq!(leases.claim(7, 0), Err(missing()));
        leases.finalize_claim(7, 3, 1, false, true);
        assert!(matches!(
            leases.grants.lock().unwrap()[&7].state,
            ReservationState::Unclaimed
        ));
        leases.claim(7, 3).unwrap();
        age_claim();
        assert_eq!(leases.claim(7, 3).unwrap(), response(2));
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

    #[test]
    fn expired_claim_cannot_release_a_new_claim() {
        let leases = LeaseDirectory::new(HashMap::new());
        leases
            .grant(7, LeaseGrantRequest { id: 7, ttl: 60 })
            .unwrap();
        let claim = || {
            let bytes = leases.claim(7, 3).unwrap();
            u64::from_be_bytes(bytes[..8].try_into().unwrap())
        };
        let old_gen = claim();
        age_claim(&leases, 7);
        leases.expire_claims(|_| true);
        let new_gen = claim();
        assert!(new_gen > old_gen);
        leases.finalize_claim(7, 3, old_gen, false, true);
        assert!(matches!(
            leases.grants.lock().unwrap()[&7].state,
            ReservationState::Claiming { generation, inflight: 1, .. } if generation == new_gen
        ));
    }

    #[tokio::test]
    async fn local_creator_routes_claim_until_apply() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = node_config(dir.path(), "127.0.0.1:1".into());
        let (e, _) = Engine::recover(Arc::new(cfg), 1).await;
        let grant = LeaseGrantRequest { id: 7, ttl: 60 };
        e.grant(grant.clone()).unwrap();
        e.leases.claim(7, 0).unwrap();
        age_claim(&e.leases, 7);
        e.finalize_claim(7, 0, 1, true);
        e.leases.expire_claims(|_| true);
        let earlier = Command {
            op: Some(RequestOp {
                request_txn: Some(TxnRequest {
                    failure: vec![leased_put()],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            grants: vec![grant.clone()],
            ..Default::default()
        };
        let mut state = e.states[0].write().unwrap();
        state.apply(&earlier, false, &mut vec![]).unwrap();
        e.leases.bind_on_apply(0, &state, &earlier);
        assert_eq!(e.leases.claim(7, 0), Err(missing()));
        assert_eq!(e.leases.claim(7, 1), Err(missing()));
        for command in [keep_alive(7), revoke()] {
            assert!(matches!(
                e.leases.route(7, &command, true),
                Ok(LeaseRoute::Shard(0))
            ));
        }
        let lookup = Command {
            lookup: Some(LeaseTimeToLiveRequest { id: 7, keys: false }),
            ..Default::default()
        };
        let route = || e.leases.route(7, &lookup, true);
        assert!(matches!(route(), Ok(LeaseRoute::Shard(0))));
        let cmd = Command {
            op: Some(leased_put()),
            grants: vec![grant],
            ..Default::default()
        };
        state.apply(&cmd, false, &mut vec![]).unwrap();
        e.leases.bind_on_apply(0, &state, &cmd);
        assert_eq!(e.leases.locate(7), Some(0));
        assert_eq!(e.leases.claim(7, 0), Ok(vec![]));
        assert_eq!(e.leases.claim(7, 1), Err(missing()));
        assert!(!e.leases.grants.lock().unwrap().contains_key(&7));
        assert!(matches!(route(), Ok(LeaseRoute::Shard(0))));
    }

    #[test]
    fn bound_reservations_leave_with_their_shard() {
        let leases = LeaseDirectory::new(HashMap::new());
        for id in 1..=3 {
            leases.grant(id, LeaseGrantRequest { id, ttl: 60 }).unwrap();
            leases.claim(id, id as usize).unwrap();
            leases.finalize_claim(id, id as usize, 1, true, true);
        }
        leases.unbind_shard(1);
        leases.replace_shard_leases(2, &mut Shard::new(0), Image::default());
        assert_eq!(
            leases
                .grants
                .lock()
                .unwrap()
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            [3]
        );
        leases.expire_claims(|_| false);
        assert!(leases.grants.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn generated_lease_id_preserves_creator() {
        for member in [1, 0x8000, 0x8001, 0xffff] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
            cfg.id = member;
            cfg.peers = [(member, cfg.peers.remove(&1).unwrap())].into();
            let (e, _) = Engine::recover(Arc::new(cfg), 1).await;
            let grant = e.grant(LeaseGrantRequest { id: 0, ttl: 60 }).unwrap();
            assert!(grant.id >= 1 << 47);
            assert_eq!((grant.id as u64) >> 47, member);
        }
    }

    #[tokio::test]
    async fn ignored_lease_stays_unclaimed() {
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), None).await;
        e.grant(LeaseGrantRequest { id: 7, ttl: 60 }).unwrap();
        let mut put = leased_put();
        put.request_put.as_mut().unwrap().lease = 0;
        e.execute(put).await.unwrap();
        let mut ignored = leased_put();
        ignored.request_put.as_mut().unwrap().ignore_lease = true;
        let mut mutations = vec![];
        ignored.visit(&mut |_, _, lease| mutations.push(lease));
        assert_eq!(mutations, [Some(0)]);
        e.execute(ignored).await.unwrap();
        assert_eq!(e.leases.local_leases().leases, [LeaseStatus { id: 7 }]);
    }

    #[tokio::test]
    async fn sparse_claim_finds_bound_voter_with_an_unavailable_peer() {
        let dir = tempfile::tempdir().unwrap();
        let mut peers = std::collections::BTreeMap::from([(3, "127.0.0.1:0".into())]);
        let nodes = start_cluster(dir.path(), &mut peers, 2, 2, 1).await;
        let client = &nodes[1];
        timeout(Duration::from_secs(10), async {
            while nodes[0].leaders[1].load(Acquire) == 0
                || !*client.peers.read().unwrap()[&1].connected.borrow()
            {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(client.shard_voters(1), [1]);
        assert!(!*client.peers.read().unwrap()[&3].connected.borrow());
        let mut put = leased_put();
        put.request_put.as_mut().unwrap().key = (0..)
            .map(|n| format!("/keyspaces/tidb/{n}/key").into_bytes())
            .find(|key| shard_for_key(key, 2) == 1)
            .unwrap();
        nodes[0]
            .grant(LeaseGrantRequest { id: 7, ttl: 60 })
            .unwrap();
        nodes[0].execute(put).await.unwrap();
        assert_eq!(client.leases.locate(7), None);
        assert_eq!(client.claim_lease(7, 1).await, Ok(None));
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
        assert!(matches!(
            e.leases.grants.lock().unwrap()[&7].state,
            ReservationState::Unclaimed
        ));
        e.quotas[0].lock().unwrap().clear();
        e.leases.claim(7, 0).unwrap();
        e.execute(RequestOp {
            request_txn: Some(TxnRequest {
                failure: vec![leased_put()],
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
        assert!(matches!(
            e.leases.grants.lock().unwrap()[&7].state,
            ReservationState::Claiming { inflight: 1, .. }
        ));
        let mut lookup = keep_alive(7);
        let bytes = e.lease(lookup.clone(), false).await.unwrap();
        assert_eq!(
            LeaseTimeToLiveResponse::decode(bytes.as_slice())
                .unwrap()
                .ttl,
            60
        );
        lookup.renew = false;
        assert_eq!(e.lease(lookup, false).await, Err(unavailable()));
        assert_eq!(e.lease(revoke(), false).await, Err(unavailable()));
        e.execute(leased_put()).await.unwrap();
        e.lease(revoke(), false).await.unwrap();
    }

    #[tokio::test]
    async fn explicit_lease_across_full_mesh_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let mut peers = std::collections::BTreeMap::from([(3, "127.0.0.1:0".into())]);
        let nodes = start_cluster(dir.path(), &mut peers, 1, 2, 0).await;
        timeout(Duration::from_secs(10), async {
            while nodes.iter().any(|e| e.leaders[0].load(Acquire) == 0) {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap();
        let client = &nodes[1];
        assert!(!*client.peers.read().unwrap()[&3].connected.borrow());
        for id in [7, (3 << 47) | 7, i64::MAX] {
            nodes[0].grant(LeaseGrantRequest { id, ttl: 60 }).unwrap();
            let lookup = Command {
                lookup: Some(LeaseTimeToLiveRequest { id, keys: true }),
                ..Default::default()
            };
            client.lease(lookup.clone(), false).await.unwrap();
            let mut put = leased_put();
            put.request_put.as_mut().unwrap().lease = id;
            client.execute(put).await.unwrap();
            let bytes = client.lease(lookup, false).await.unwrap();
            let ttl = LeaseTimeToLiveResponse::decode(bytes.as_slice()).unwrap();
            assert_eq!(ttl.keys, [b"/keyspaces/tidb/1/key".to_vec()]);
            let revoke = Command {
                revoke: vec![id],
                ..Default::default()
            };
            client.lease(revoke.clone(), false).await.unwrap();
            assert_eq!(client.call(0, revoke, false).await, Err(missing()));
        }
    }

    #[tokio::test]
    async fn unavailable_lease_creator_stops_before_proposal() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.peers.insert(2, "127.0.0.1:0".into());
        let (e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        e.refresh_peers();
        e.grant(LeaseGrantRequest { id: 7, ttl: 60 }).unwrap();
        let (_, inputs) = workers.pop().unwrap();
        let op = RequestOp {
            request_put: Some(PutRequest {
                key: b"key".into(),
                lease: (2 << 47) | 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        let txn = RequestOp {
            request_txn: Some(TxnRequest {
                success: vec![leased_put(), op],
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(e.execute(txn).await, Err(unavailable()));
        assert_eq!(e.leases.local_leases().leases, [LeaseStatus { id: 7 }]);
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
            age_claim(&e.leases, id);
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
