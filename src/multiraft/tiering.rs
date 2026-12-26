use super::*;

pub(super) type Flights = Mutex<HashMap<(usize, Arc<str>), Arc<Notify>>>;

struct RehydrateInflight;

impl RehydrateInflight {
    fn start() -> Self {
        metrics::COLD_REHYDRATE_INFLIGHT.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for RehydrateInflight {
    fn drop(&mut self) {
        metrics::COLD_REHYDRATE_INFLIGHT.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Flight<'a> {
    flights: &'a Flights,
    key: (usize, Arc<str>),
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.flights
            .lock()
            .unwrap()
            .remove(&self.key)
            .unwrap()
            .notify_waiters();
    }
}

struct PackMeta {
    shard: usize,
    total_bytes: u64,
}

#[derive(Default)]
struct ColdPacks {
    seq: u64,
    packs: HashMap<Arc<str>, PackMeta>,
}

pub(super) async fn fetch_bucket(s3: &S3Client, stub: &ColdStub) -> Result<Vec<u8>, Error> {
    let bytes = s3
        .get_range(&stub.object_key, stub.offset, stub.len as u64)
        .await
        .map_err(|e| (status::UNAVAILABLE, e.to_string()))?;
    if crc32fast::hash(&bytes) != stub.crc32 {
        return Err((status::DATA_LOSS, "cold bucket CRC mismatch".into()));
    }
    Ok(bytes)
}

impl Engine {
    async fn rehydrate(&self, shard: usize, ks: Arc<str>, stub: ColdStub) -> Result<(), Error> {
        let key = (shard, ks);
        let wait = {
            let mut flights = self.rehydrating.lock().unwrap();
            if let Some(n) = flights.get(&key) {
                Some(n.clone().notified_owned())
            } else {
                flights.insert(key.clone(), Arc::new(Notify::new()));
                None
            }
        };
        if let Some(wait) = wait {
            wait.await;
            return Ok(());
        }
        let flight = Flight {
            flights: &self.rehydrating,
            key,
        };
        let ks = &flight.key.1;
        let state = &self.states[shard];
        // The previous flight may have finished between target discovery and registration.
        if !state.read().unwrap().is_cold(ks, &stub) {
            return Ok(());
        }
        let bytes = {
            let _permit = self.rehydrate_limit.acquire().await.unwrap();
            let _inflight = RehydrateInflight::start();
            fetch_bucket(self.cfg.s3.as_ref().unwrap(), &stub).await?
        };
        let mut state = state.write().unwrap();
        if state.install_rehydrated(ks, &stub, &bytes)? {
            metrics::COLD_KEYSPACES.fetch_sub(1, Ordering::Relaxed);
            metrics::COLD_REHYDRATIONS.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn ensure_hot(
        &self,
        i: usize,
        targets: impl Fn(&Shard) -> Vec<(Arc<str>, ColdStub)>,
    ) -> Result<(), Error> {
        if self.cfg.s3.is_none() {
            return Ok(());
        }
        // Long exports and compactions can outlast the idle timeout. Keep earlier
        // ranges resident until the last fetch completes.
        let mut guard = None;
        loop {
            let cold = {
                let state = self.states[i].read().unwrap();
                let cold = targets(&state);
                if !cold.is_empty() && guard.is_none() {
                    guard = Some(state.eviction_guard.clone())
                }
                cold
            };
            if cold.is_empty() {
                return Ok(());
            }
            for (ks, stub) in cold {
                self.rehydrate(i, ks, stub).await?
            }
        }
    }

    pub(super) async fn ensure_hot_for_command(&self, i: usize, c: &Command) -> Result<(), Error> {
        self.ensure_hot(i, |s| s.cold_targets_for_command(c)).await
    }

    pub(super) async fn ensure_hot_for_watch(
        &self,
        i: usize,
        w: &WatchCreateRequest,
    ) -> Result<(), Error> {
        self.ensure_hot(i, |s| s.cold_targets_for_watch(w)).await
    }

    pub(super) async fn hot_read(
        &self,
        i: usize,
        c: &Command,
    ) -> Result<std::sync::RwLockReadGuard<'_, Shard>, Error> {
        loop {
            {
                let state = self.states[i].read().unwrap();
                if state.cold_targets_for_command(c).is_empty() {
                    return Ok(state);
                }
            }
            self.ensure_hot_for_command(i, c).await?;
        }
    }

    async fn upload_pack<T>(
        &self,
        s3: &S3Client,
        i: usize,
        tracker: &mut ColdPacks,
        targets: Vec<(Arc<str>, T, Vec<u8>)>,
    ) -> io::Result<Vec<(Arc<str>, T, ColdStub)>> {
        tracker.seq += 1;
        let seq = tracker.seq;
        let object_key: Arc<str> =
            format!("cold/node-{}/shard-{i}/pack-{seq:016}.bin", self.cfg.id).into();
        let mut pack = vec![];
        let mut entries = vec![];
        for (ks, previous, bytes) in targets {
            let stub = ColdStub {
                object_key: object_key.clone(),
                offset: pack.len() as u64,
                len: bytes.len() as u32,
                crc32: crc32fast::hash(&bytes),
            };
            pack.extend(bytes);
            entries.push((ks, previous, stub));
        }
        s3.put_object(&object_key, &pack).await?;
        tracker.packs.insert(
            object_key,
            PackMeta {
                shard: i,
                total_bytes: pack.len() as u64,
            },
        );
        Ok(entries)
    }

    async fn evict(
        &self,
        s3: &S3Client,
        i: usize,
        idle_ms: i64,
        tracker: &mut ColdPacks,
    ) -> io::Result<()> {
        let targets = self.states[i]
            .read()
            .unwrap()
            .collect_evictable(idle_ms, 256, 4 << 20);
        if targets.is_empty() {
            return Ok(());
        }
        let evicted = self.upload_pack(s3, i, tracker, targets).await?;
        let mut state = self.states[i].write().unwrap();
        let count = state.commit_evictions(evicted, idle_ms) as u64;
        metrics::COLD_KEYSPACES.fetch_add(count, Ordering::Relaxed);
        metrics::COLD_EVICTIONS.fetch_add(count, Ordering::Relaxed);
        Ok(())
    }

    async fn compact_pack(
        &self,
        s3: &S3Client,
        i: usize,
        tracker: &mut ColdPacks,
        stubs: Vec<(Arc<str>, ColdStub)>,
    ) -> io::Result<()> {
        let mut targets = Vec::with_capacity(stubs.len());
        for (ks, stub) in stubs {
            let bytes = fetch_bucket(s3, &stub)
                .await
                .map_err(|(_, msg)| io::Error::other(msg))?;
            targets.push((ks, stub, bytes));
        }
        let replacements = self.upload_pack(s3, i, tracker, targets).await?;
        self.states[i]
            .write()
            .unwrap()
            .rewrite_cold_stubs(replacements);
        metrics::COLD_PACKS_COMPACTED.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn sweep_shard(&self, s3: &S3Client, i: usize, idle_ms: i64, tracker: &mut ColdPacks) {
        if let Err(err) = self.evict(s3, i, idle_ms, tracker).await {
            eprintln!("cold pack upload failed: {err}");
        }
        let stubs = self.states[i].read().unwrap().cold_stubs();
        let mut live = HashMap::new();
        for (ks, stub) in stubs {
            let (bytes, entries) = live
                .entry(stub.object_key.clone())
                .or_insert_with(|| (0u64, Vec::new()));
            *bytes += u64::from(stub.len);
            entries.push((ks, stub));
        }
        let mut dead = vec![];
        let mut sparse = vec![];
        for (key, meta) in &tracker.packs {
            if meta.shard != i {
                continue;
            }
            match live.remove(key) {
                None => dead.push(key.clone()),
                Some((bytes, entries)) if bytes > 0 && bytes * 4 < meta.total_bytes => {
                    sparse.push(entries)
                }
                _ => {}
            }
        }
        for entries in sparse {
            if let Err(err) = self.compact_pack(s3, i, tracker, entries).await {
                eprintln!("cold pack compaction failed: {err}");
            }
        }
        // Only this sweeper publishes stubs, always to fresh keys. Once dead,
        // a pack can only be read by a pre-existing capture or rehydration.
        // Revisit compacted packs on the next pass.
        for key in dead {
            if Arc::strong_count(&self.states[i].read().unwrap().eviction_guard) != 1
                || self
                    .rehydrating
                    .lock()
                    .unwrap()
                    .keys()
                    .any(|(s, _)| *s == i)
            {
                break;
            }
            match s3.delete_object(&key).await {
                Ok(()) => {
                    tracker.packs.remove(&key);
                    metrics::COLD_PACKS_DELETED.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => eprintln!("cold pack deletion failed for {key}: {err}"),
            }
        }
    }

    pub(super) async fn sweep(self: Arc<Self>, s3: S3Client) {
        let idle = self.cfg.cold_idle_sec;
        let idle_ms = i64::try_from(idle.saturating_mul(1000)).unwrap_or(i64::MAX);
        let interval = Duration::from_millis((idle_ms / 2).clamp(500, 30_000) as u64);
        let mut tracker = ColdPacks {
            seq: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64,
            packs: HashMap::new(),
        };
        loop {
            sleep(interval).await;
            for i in 0..self.states.len() {
                self.sweep_shard(&s3, i, idle_ms, &mut tracker).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{single_node, test_s3};
    use super::*;
    // Serialize tests that share process-wide cold metrics.
    static COLD_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn assert_inflight(count: usize) {
        assert!(metrics::render(0).contains(&format!(
            "# TYPE etcd_plus_cold_rehydrate_inflight gauge\netcd_plus_cold_rehydrate_inflight {count}\n"
        )));
    }

    #[tokio::test]
    async fn dead_pack_gc() {
        check_pack_gc(5).await;
    }

    #[tokio::test]
    async fn sparse_pack_compaction() {
        check_pack_gc(4).await;
    }

    async fn check_pack_gc(read_count: u8) {
        let _lock = COLD_TEST.lock().await;
        let (endpoint, _store) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), Some(s3.clone())).await;
        let mut tracker = ColdPacks::default();
        let deleted = metrics::COLD_PACKS_DELETED.load(Ordering::Relaxed);
        let compacted = metrics::COLD_PACKS_COMPACTED.load(Ordering::Relaxed);
        let key = |i| format!("/keyspaces/tidb/{i}/x").into_bytes();
        for i in 1..=5 {
            e.execute(RequestOp {
                request_put: Some(PutRequest {
                    key: key(i),
                    value: vec![i; 128],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        e.sweep_shard(&s3, 0, 0, &mut tracker).await;
        assert_eq!(tracker.packs.len(), 1);
        let old = tracker.packs.keys().next().unwrap().clone();
        assert!(s3.get_object(&old).await.unwrap().is_some());
        let capture = e.states[0].read().unwrap().capture();
        let read = |i| {
            let e = e.clone();
            async move {
                let bytes = e
                    .execute(RequestOp {
                        request_range: Some(RangeRequest {
                            key: key(i),
                            serializable: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let response = RangeResponse::decode(bytes.as_slice()).unwrap();
                assert_eq!(response.kvs[0].value, vec![i; 128]);
            }
        };
        for i in 1..=read_count {
            read(i).await;
        }
        // Keep hot buckets resident while sweeping the original pack.
        e.sweep_shard(&s3, 0, i64::MAX, &mut tracker).await;
        if read_count == 4 {
            let stubs = e.states[0].read().unwrap().cold_stubs();
            assert_eq!(stubs.len(), 1);
            assert_ne!(stubs[0].1.object_key, old);
            assert_eq!(
                metrics::COLD_PACKS_COMPACTED.load(Ordering::Relaxed),
                compacted + 1
            );
            e.sweep_shard(&s3, 0, i64::MAX, &mut tracker).await;
        }
        assert!(s3.get_object(&old).await.unwrap().is_some());
        drop(capture);
        e.sweep_shard(&s3, 0, i64::MAX, &mut tracker).await;
        assert!(s3.get_object(&old).await.unwrap().is_none());
        assert_eq!(
            metrics::COLD_PACKS_DELETED.load(Ordering::Relaxed),
            deleted + 1
        );
        if read_count == 4 {
            read(5).await;
        }
        assert!(e.states[0].read().unwrap().cold_stubs().is_empty());
    }

    #[tokio::test]
    async fn lease_read_rechecks_term_and_commit_after_rehydration() {
        use std::{
            future::Future,
            task::{Context, Waker},
        };
        let _lock = COLD_TEST.lock().await;
        let (endpoint, _store) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = super::super::tests::node_config(dir.path(), "127.0.0.1:1".into());
        cfg.s3 = Some(s3.clone());
        let (e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (_, mut inputs) = workers.pop().unwrap();
        let put = Command {
            op: Some(RequestOp {
                request_put: Some(PutRequest {
                    key: b"/keyspaces/tidb/1/x".to_vec(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        e.states[0]
            .write()
            .unwrap()
            .apply(&put, false, &mut vec![])
            .unwrap();
        let ls = &e.lease_states[0];
        ls.term.store(1, Release);
        ls.lease_until_ns.store(u64::MAX, Release);
        let mut tracker = ColdPacks::default();
        for changed in [&ls.term, &ls.lead_commit] {
            e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
            let mut read = std::pin::pin!(e.call(
                0,
                Command {
                    export: true,
                    ..Default::default()
                },
                false
            ));
            assert!(read
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending());
            assert_eq!(e.rehydrating.lock().unwrap().len(), 1);
            changed.fetch_add(1, Release);
            tokio::select! {
                result = &mut read => panic!("expected ReadIndex fallback, got {result:?}"),
                msg = inputs.recv() => assert!(matches!(msg, Some((0, Input::Call(_, _))))),
            }
        }
    }

    #[tokio::test]
    async fn bounded_cold_rehydration() {
        let _lock = COLD_TEST.lock().await;
        let (endpoint, store) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), Some(s3.clone())).await;
        let gate = Arc::new(Semaphore::new(0));
        *store.range_gate.lock().unwrap() = Some(gate.clone());
        let key = |i| format!("/keyspaces/tidb/{i}/x").into_bytes();
        for i in 1..=6 {
            e.execute(RequestOp {
                request_put: Some(PutRequest {
                    key: key(i),
                    value: vec![i],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        let mut tracker = ColdPacks::default();
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let read = |i| {
            let e = e.clone();
            tokio::spawn(async move {
                let bytes = e
                    .execute(RequestOp {
                        request_range: Some(RangeRequest {
                            key: key(i),
                            serializable: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let response = RangeResponse::decode(bytes.as_slice()).unwrap();
                assert_eq!(response.kvs.len(), 1);
                assert_eq!(response.kvs[0].value, vec![i]);
            })
        };
        let stats = &store;
        let wait_for_ranges = |n| async move {
            timeout(Duration::from_secs(5), async {
                while stats.active_ranges.load(Ordering::SeqCst) != n {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_inflight(n);
        };
        let reads: Vec<_> = (1..=6).map(read).collect();
        wait_for_ranges(2).await;
        gate.add_permits(6);
        for task in reads {
            task.await.unwrap();
        }
        assert_eq!(store.gets.load(Ordering::SeqCst), 6);
        assert_eq!(store.peak_ranges.load(Ordering::SeqCst), 2);
        assert_inflight(0);

        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let task = read(1);
        wait_for_ranges(1).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_inflight(0);
        assert_eq!(e.rehydrate_limit.available_permits(), 2);

        // Retry the cancelled read and leave the global cold-keyspace gauge clean.
        *store.range_gate.lock().unwrap() = None;
        for i in 1..=6 {
            read(i).await.unwrap();
        }
        assert_inflight(0);
    }

    #[tokio::test]
    async fn cold_mvcc_and_snapshot() {
        let _lock = COLD_TEST.lock().await;
        let (endpoint, store) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), Some(s3.clone())).await;
        let key = b"/keyspaces/tidb/1/x";
        let put = |value| RequestOp {
            request_put: Some(PutRequest {
                key: key.into(),
                value: vec![value],
                ..Default::default()
            }),
            ..Default::default()
        };
        let range = |revision| RequestOp {
            request_range: Some(RangeRequest {
                key: key.into(),
                revision,
                serializable: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        e.execute(put(1)).await.unwrap();
        let first = e.execute(range(0)).await.unwrap();
        let original = RangeResponse::decode(first.as_slice())
            .unwrap()
            .kvs
            .remove(0);
        let mut tracker = ColdPacks::default();
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        store.corrupt.store(true, Ordering::SeqCst);
        assert_eq!(e.execute(range(0)).await.unwrap_err().0, status::DATA_LOSS);
        assert_inflight(0);
        assert!(e.rehydrating.lock().unwrap().is_empty());
        let (a, b) = tokio::join!(e.execute(range(0)), e.execute(range(0)));
        assert_eq!(a.unwrap(), first);
        assert_eq!(b.unwrap(), first);
        assert_eq!(store.gets.load(Ordering::SeqCst), 2);
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        // Replicated entries can reach apply without passing through the local call path.
        let (tx, rx) = oneshot::channel();
        e.send(
            0,
            Input::Call(
                Box::new(Command {
                    op: Some(put(2)),
                    ..Default::default()
                }),
                tx,
            ),
        );
        timeout(Duration::from_secs(5), rx)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let history = e.execute(range(original.mod_revision)).await.unwrap();
        assert_eq!(
            RangeResponse::decode(history.as_slice()).unwrap().kvs,
            [original]
        );
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let cas = RequestOp {
            request_txn: Some(TxnRequest {
                compare: vec![Compare {
                    key: key.into(),
                    version: 2,
                    ..Default::default()
                }],
                success: vec![put(3)],
                failure: vec![],
            }),
            ..Default::default()
        };
        let result = e.execute(cas).await.unwrap();
        assert!(TxnResponse::decode(result.as_slice()).unwrap().succeeded);
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let delete = RequestOp {
            request_delete_range: Some(DeleteRangeRequest {
                key: key.into(),
                prev_kv: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let result = e.execute(delete).await.unwrap();
        let deleted = DeleteRangeResponse::decode(result.as_slice()).unwrap();
        assert_eq!(deleted.prev_kvs[0].value, [3]);
        assert_eq!(deleted.prev_kvs[0].version, 3);
        let expected = e.export(0).await.unwrap();
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let capture = e.states[0].read().unwrap().capture();
        let data = tokio::task::spawn_blocking(move || {
            encode_snapshot(capture, Membership::default(), Some(&s3))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(metrics::COLD_KEYSPACES.load(Ordering::Relaxed), 1);
        e.leases.replace_shard_leases(
            0,
            &mut e.states[0].write().unwrap(),
            Image::decode(data.as_slice()).unwrap(),
        );
        assert_eq!(metrics::COLD_KEYSPACES.load(Ordering::Relaxed), 0);
        let restored = e.export(0).await.unwrap();
        assert_eq!(
            Image::decode(expected.1).unwrap(),
            Image::decode(restored.1).unwrap()
        );
    }
}
