use etcd_plus::pb::*;
use prost::Message;
use rcgen::{BasicConstraints, Certificate, CertificateParams, IsCa, KeyPair};
use std::{
    fs,
    net::TcpListener,
    process::{Child, Command},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_rustls::TlsConnector;

struct Node(Child);
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        self.0.wait().unwrap();
    }
}
struct Cluster {
    nodes: Vec<Option<Node>>,
    dir: TempDir,
    addrs: Vec<String>,
    tls: bool,
}
impl Cluster {
    fn new(tls: bool) -> Self {
        Self::with_capacity(tls, 4)
    }
    fn with_capacity(tls: bool, size: usize) -> Self {
        let ports: Vec<_> = (0..3 * size)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        Self {
            nodes: (0..size).map(|_| None).collect(),
            dir: tempfile::tempdir().unwrap(),
            addrs: ports
                .iter()
                .map(|p| p.local_addr().unwrap().to_string())
                .collect(),
            tls,
        }
    }
    fn start(&mut self, id: usize, join: bool) {
        let shards = if self.nodes.len() == 6 { "16" } else { "4" };
        self.nodes[id - 1] = Some(Node(self.command(id, join, shards).spawn().unwrap()));
    }
    fn command(&self, id: usize, join: bool, shards: &str) -> Command {
        let size = self.nodes.len();
        let sparse = size == 6;
        let ids: &[usize] = if sparse {
            &[1, 2, 3, 4, 5, 6]
        } else if id == 4 {
            &[1, 2, 4]
        } else {
            &[1, 2, 3]
        };
        let peers = |offset: usize| {
            ids.iter()
                .map(|i| format!("{i}={}", self.addrs[offset + i - 1]))
                .collect::<Vec<_>>()
                .join(",")
        };
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_etcd-plus"));
        cmd.current_dir(self.dir.path()).args([
            "--shards",
            shards,
            "--replication-factor",
            if sparse { "3" } else { "0" },
            "--id",
            &id.to_string(),
            "--data-dir",
            &format!("node{id}"),
            "--listen-client",
            &self.addrs[id - 1],
            "--listen-peer",
            &self.addrs[id + size - 1],
            "--stats-addr",
            &self.addrs[id + 2 * size - 1],
            "--peers",
            &peers(size),
            "--client-peers",
            &peers(0),
        ]);
        if join {
            cmd.arg("--join");
        }
        if self.tls {
            for prefix in ["client", "peer", "stats"] {
                cmd.args([
                    &format!("--{prefix}-tls-cert"),
                    "cert",
                    &format!("--{prefix}-tls-key"),
                    "key",
                ]);
                if prefix != "stats" {
                    cmd.args([&format!("--{prefix}-tls-ca"), "ca"]);
                }
            }
        }
        cmd
    }
    fn stop(&mut self, id: usize) {
        self.nodes[id - 1] = None
    }
    fn launch(&mut self) {
        for i in 1..=3 {
            self.start(i, false)
        }
    }
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
async fn rpc<T: Message + Default>(
    stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    method: &str,
    q: &impl Message,
) -> Result<T> {
    let (mut client, conn) = h2::client::handshake(stream).await?;
    tokio::spawn(conn);
    let req = http::Request::post(format!("https://localhost/etcdserverpb.{method}"))
        .header("content-type", "application/grpc")
        .body(())?;
    let (res, mut send) = client.send_request(req, false)?;
    send.send_data(frame(&q.encode_to_vec()), true)?;
    unary_response(res).await
}

async fn unary_response<T: Message + Default>(res: h2::client::ResponseFuture) -> Result<T> {
    let mut body = res.await?.into_body();
    let mut bytes = bytes::BytesMut::new();
    while let Some(chunk) = body.data().await {
        bytes.extend_from_slice(&chunk?)
    }
    let trailers = body.trailers().await?.ok_or("no trailers")?;
    if trailers["grpc-status"] != "0" {
        return Err(format!("{trailers:?}").into());
    }
    Ok(T::decode(
        decode_frame(&mut bytes, 8 << 20)?.ok_or("empty response")?,
    )?)
}

async fn call<T: Message + Default>(addr: &str, method: &str, q: impl Message) -> T {
    timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(s) = TcpStream::connect(addr).await {
                match rpc(s, method, &q).await {
                    Ok(r) => return r,
                    Err(err) if err.to_string().contains("no leader") => {}
                    Err(err) => panic!("{method}: {err}"),
                }
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{method} timed out at {addr}"))
}

fn key(i: usize) -> Vec<u8> {
    format!("/keyspaces/tidb/{i}/value").into_bytes()
}
async fn read(addr: &str, i: usize) -> KeyValue {
    let response: RangeResponse = call(
        addr,
        "KV/Range",
        RangeRequest {
            key: key(i),
            ..Default::default()
        },
    )
    .await;
    response.kvs.into_iter().next().unwrap()
}
async fn cas(addr: &str, i: usize) {
    let prev = read(addr, i).await;
    let value = (prev.mod_revision + 1).to_be_bytes().to_vec();
    let q = TxnRequest {
        compare: vec![Compare {
            key: key(i),
            target: 2,
            mod_revision: prev.mod_revision,
            ..Default::default()
        }],
        success: vec![RequestOp {
            request_put: Some(PutRequest {
                key: key(i),
                value: value.clone(),
                ..Default::default()
            }),
            ..Default::default()
        }],
        failure: vec![],
    };
    let r: TxnResponse = call(addr, "KV/Txn", q).await;
    // A leader can commit before a lost reply. The retried compare must
    // observe exactly the same single write in that case.
    let current = read(addr, i).await;
    assert_eq!(current.value, value);
    assert_eq!(current.version, prev.version + 1);
    assert_eq!(r.header.unwrap().revision, current.mod_revision);
    assert_eq!(r.responses.len(), usize::from(r.succeeded));
}

async fn get(mut s: impl AsyncRead + AsyncWrite + Unpin, path: &str) -> String {
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.1 200"));
    out
}

#[tokio::test]
async fn online_shard_rebalance() {
    let mut c = Cluster::with_capacity(false, 6);
    for id in 1..=6 {
        c.start(id, false)
    }
    // One FNV keyspace per shard, in shard order.
    let keys = [5, 17, 3, 4, 9, 2, 7, 8, 14, 6, 12, 15, 1, 13, 16, 0];
    for i in keys {
        let _: PutResponse = call(
            &c.addrs[0],
            "KV/Put",
            PutRequest {
                key: key(i),
                value: vec![i as u8],
                ..Default::default()
            },
        )
        .await;
    }
    timeout(Duration::from_secs(10), async {
        loop {
            let stream = TcpStream::connect(&c.addrs[17]).await.unwrap();
            if get(stream, "/admin/topology")
                .await
                .contains(r#""version":1,"#)
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let addr = &c.addrs[0];
    let post = async |args: &str| {
        let mut s = TcpStream::connect(&c.addrs[17]).await.unwrap();
        s.write_all(format!("POST /admin/rebalance?{args} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        out
    };
    assert!(post("shard=0&from=1&to=4")
        .await
        .starts_with("HTTP/1.1 400"));
    let (stop, mut done) = tokio::sync::oneshot::channel();
    let traffic = async {
        let mut writes = 0;
        loop {
            cas(addr, 17).await;
            writes += 1;
            if done.try_recv().is_ok() {
                break writes;
            }
        }
    };
    let migrate = async {
        let response = post("shard=1&from=1&to=4").await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.ends_with(r#"{"shard":1,"voters":[4, 2, 3],"version":2}"#));
        stop.send(()).unwrap();
    };
    let (writes, ()) = tokio::join!(traffic, migrate);
    assert_eq!(read(addr, 17).await.version, 1 + writes);
    cas(addr, 17).await;
    c.stop(1);
    for i in keys {
        let kv = read(&c.addrs[3], i).await;
        if i == 17 {
            assert_eq!(kv.version, 2 + writes)
        } else {
            assert_eq!(kv.value, [i as u8])
        }
    }
    for addr in &c.addrs[1..4] {
        cas(addr, 17).await;
    }
}

#[tokio::test]
async fn dynamic_member_replacement_under_load() {
    let mut c = Cluster::new(false);
    c.launch();
    let addr = c.addrs[1].clone();
    // Single digit keyspaces 0..4 map to distinct FNV buckets modulo four.
    for i in 0..4 {
        let _: PutResponse = call(
            &addr,
            "KV/Put",
            PutRequest {
                key: key(i),
                value: vec![i as u8],
                ..Default::default()
            },
        )
        .await;
    }
    let progress = Arc::new(AtomicU64::new(0));
    let (stop, mut stopped) = tokio::sync::oneshot::channel();
    let load = tokio::spawn({
        let progress = progress.clone();
        let addr = addr.clone();
        async move {
            for i in 0.. {
                cas(&addr, i % 4).await;
                progress.fetch_add(1, Ordering::Relaxed);
                if stopped.try_recv().is_ok() {
                    break;
                }
            }
        }
    });
    let wait_for_progress = async |n| {
        timeout(Duration::from_secs(15), async {
            while progress.load(Ordering::Relaxed) <= n {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    };
    wait_for_progress(0).await;
    c.stop(3);
    let removed: MemberListResponse =
        call(&addr, "Cluster/MemberRemove", MemberRemoveRequest { id: 3 }).await;
    assert_eq!(
        removed.members.iter().map(|p| p.id).collect::<Vec<_>>(),
        [1, 2]
    );
    let added: MemberAddResponse = call(
        &addr,
        "Cluster/MemberAdd",
        MemberAddRequest {
            peer_urls: vec![format!("http://{}", c.addrs[7])],
            is_learner: false,
        },
    )
    .await;
    assert_eq!(added.member.unwrap().id, 4);
    c.start(4, true);
    timeout(Duration::from_secs(12), async {
        while !(0..4).all(|i| c.dir.path().join(format!("node4/snap/{i}.snap")).exists()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("joiner did not install all shard snapshots");
    wait_for_progress(progress.load(Ordering::Relaxed) + 4).await;
    for i in 0..4 {
        read(&c.addrs[3], i).await;
    }
    c.stop(1);
    wait_for_progress(progress.load(Ordering::Relaxed) + 4).await;
    stop.send(()).unwrap();
    load.await.unwrap();
    for i in 0..4 {
        cas(&c.addrs[3], i).await;
    }
    c.stop(4);
    c.start(4, false);
    // Serializable reads must recover the installed data locally, without forwarding.
    for i in 0..4 {
        let local: RangeResponse = call(
            &c.addrs[3],
            "KV/Range",
            RangeRequest {
                key: key(i),
                serializable: true,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(local.kvs[0].key, key(i));
    }
    for i in 0..4 {
        cas(&addr, i).await;
    }
    c.stop(2);
    c.start(2, false);
    for i in 0..4 {
        cas(&c.addrs[3], i).await;
    }
    for node in [&addr, &c.addrs[3]] {
        let list: MemberListResponse =
            call(node, "Cluster/MemberList", MemberListRequest::default()).await;
        assert_eq!(
            list.members.iter().map(|p| p.id).collect::<Vec<_>>(),
            [1, 2, 4]
        );
    }
}

fn authority() -> (Certificate, KeyPair) {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    (params.self_signed(&key).unwrap(), key)
}

fn leaf(ca: &(Certificate, KeyPair)) -> (Certificate, KeyPair) {
    let key = KeyPair::generate().unwrap();
    let params = CertificateParams::new(vec!["127.0.0.1".into()]).unwrap();
    (params.signed_by(&key, &ca.0, &ca.1).unwrap(), key)
}

fn connector(ca: &Certificate, pair: Option<&(Certificate, KeyPair)>) -> TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.der().clone()).unwrap();
    let builder = rustls::ClientConfig::builder().with_root_certificates(roots);
    let mut config = if let Some((cert, key)) = pair {
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der());
        builder
            .with_client_auth_cert(vec![cert.der().clone()], key.into())
            .unwrap()
    } else {
        builder.with_no_client_auth()
    };
    config.alpn_protocols.push(b"h2".to_vec());
    TlsConnector::from(Arc::new(config))
}
async fn connect(
    addr: &str,
    tls: &TlsConnector,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
    let stream = TcpStream::connect(addr).await?;
    Ok(tls.connect("127.0.0.1".try_into()?, stream).await?)
}

#[tokio::test]
async fn mtls_rotation_and_metrics() {
    let ca = authority();
    let first = leaf(&ca);
    let client = connector(&ca.0, Some(&leaf(&ca)));
    let mut c = Cluster::new(true);
    let dir = c.dir.path().to_owned();
    fs::write(dir.join("ca"), ca.0.pem()).unwrap();
    fs::write(dir.join("cert"), first.0.pem()).unwrap();
    fs::write(dir.join("key"), first.1.serialize_pem()).unwrap();
    c.launch();
    let addr = &c.addrs[0];
    timeout(Duration::from_secs(10), async {
        for i in 0..4 {
            let q = PutRequest {
                key: key(i),
                value: vec![42],
                ..Default::default()
            };
            loop {
                if let Ok(s) = connect(addr, &client).await {
                    assert_eq!(s.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
                    if rpc::<PutResponse>(s, "KV/Put", &q).await.is_ok() {
                        break;
                    }
                }
                sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .unwrap();
    for i in 0..4 {
        let r: RangeResponse = rpc(
            connect(&c.addrs[1], &client).await.unwrap(),
            "KV/Range",
            &RangeRequest {
                key: key(i),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(r.kvs[0].value, [42]);
    }
    let list = MemberListRequest::default();
    let r: MemberListResponse = rpc(
        connect(addr, &client).await.unwrap(),
        "Cluster/MemberList",
        &list,
    )
    .await
    .unwrap();
    assert_eq!(r.members.len(), 3);
    for m in r.members {
        assert!(m.peer_urls[0].starts_with("https://"));
        assert!(m.client_urls[0].starts_with("https://"));
    }
    for bad in [
        connector(&ca.0, None),
        connector(&ca.0, Some(&leaf(&authority()))),
    ] {
        if let Ok(mut s) = connect(&c.addrs[4], &bad).await {
            // TLS 1.3 may deliver the authentication alert on the first read.
            let err = timeout(Duration::from_secs(2), s.read_u8())
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        }
        if let Ok(s) = connect(addr, &bad).await {
            assert!(rpc::<MemberListResponse>(s, "Cluster/MemberList", &list)
                .await
                .is_err());
        }
    }
    assert!(rpc::<MemberAddResponse>(
        connect(addr, &client).await.unwrap(),
        "Cluster/MemberAdd",
        &MemberAddRequest::default()
    )
    .await
    .is_err());
    let metrics = get(connect(&c.addrs[8], &client).await.unwrap(), "/metrics").await;
    assert_eq!(metrics.matches("# TYPE ").count(), 17);
    for family in [
        "s3_checkpoints_total",
        "cold_packs_deleted_total",
        "cold_packs_compacted_total",
        "cold_keyspaces",
        "cold_evictions_total",
        "cold_rehydrations_total",
        "cold_rehydrate_inflight",
        "rpc_duration_seconds",
        "rpc_errors_total",
        "wal_sync_duration_seconds",
        "wal_segments",
        "wal_reclaimed_segments_total",
        "snapshots_total",
        "leader_changes_total",
        "leader_shards",
        "watch_streams",
        "keyspace_quota_rejections_total",
    ] {
        assert!(metrics.contains(&format!("# TYPE etcd_plus_{family} ")));
    }
    assert!(metrics
        .contains("etcd_plus_rpc_errors_total{method=\"MemberAdd\",code=\"InvalidArgument\"} 1"));
    assert!(metrics.contains("etcd_plus_wal_segments 1"));
    assert!(metrics.contains("etcd_plus_rpc_duration_seconds_bucket{method=\"Put\",le=\"+Inf\"}"));
    assert!(get(connect(&c.addrs[8], &client).await.unwrap(), "/stats")
        .await
        .contains("rss_bytes"));

    let second = leaf(&ca);
    fs::write(dir.join("cert"), second.0.pem()).unwrap();
    sleep(Duration::from_millis(1100)).await;
    let s = connect(addr, &client).await.unwrap();
    assert_eq!(
        &s.get_ref().1.peer_certificates().unwrap()[0],
        first.0.der()
    );
    fs::write(dir.join("key"), second.1.serialize_pem()).unwrap();
    sleep(Duration::from_millis(1100)).await;
    for a in [addr, &c.addrs[4], &c.addrs[8]] {
        let s = connect(a, &client).await.unwrap();
        assert_eq!(
            &s.get_ref().1.peer_certificates().unwrap()[0],
            second.0.der()
        );
    }
    rpc::<MemberListResponse>(
        connect(addr, &client).await.unwrap(),
        "Cluster/MemberList",
        &list,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn multiplexed_range_burst() -> Result<()> {
    let mut c = Cluster::new(false);
    c.launch();
    let addr = &c.addrs[0];
    let range = RangeRequest {
        key: key(1),
        serializable: true,
        ..Default::default()
    };
    let _: RangeResponse = call(addr, "KV/Range", range.clone()).await;
    // Allow responses to arrive out of order without exhausting the client DATA budget.
    let (mut client, conn) = h2::client::Builder::new()
        .initial_connection_window_size(4 << 20)
        .handshake(TcpStream::connect(addr).await?)
        .await?;
    let data = frame(&range.encode_to_vec());
    let mut responses = Vec::new();
    // Queue the entire burst before driving the connection so handlers cannot
    // drain individual DATA frames as we enqueue them.
    for _ in 0..256 {
        let req = http::Request::post("http://localhost/etcdserverpb.KV/Range")
            .header("content-type", "application/grpc")
            .body(())?;
        let (res, mut send) = client.send_request(req, false)?;
        send.send_data(data.slice(..5), false)?;
        send.send_data(data.slice(5..), true)?;
        responses.push(res);
    }
    let driver = tokio::spawn(conn);
    timeout(Duration::from_secs(10), async {
        for res in responses {
            unary_response::<RangeResponse>(res).await?;
        }
        drop(client);
        driver.await??;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn slow_watch_closes_even_when_flow_control_blocks_writes() {
    let mut c = Cluster::new(false);
    c.launch();
    let addr = &c.addrs[0];
    let put = PutRequest {
        key: key(1),
        ..Default::default()
    };
    let _: PutResponse = call(addr, "KV/Put", put.clone()).await;
    let (mut client, conn) = h2::client::Builder::new()
        .initial_window_size(1)
        .handshake::<_, bytes::Bytes>(TcpStream::connect(addr).await.unwrap())
        .await
        .unwrap();
    tokio::spawn(conn);
    let request = http::Request::post("http://localhost/etcdserverpb.Watch/Watch")
        .body(())
        .unwrap();
    let (response, mut send) = client.send_request(request, false).unwrap();
    let watch = WatchRequest {
        create_request: Some(WatchCreateRequest {
            key: key(1),
            ..Default::default()
        }),
        ..Default::default()
    };
    send.send_data(frame(&watch.encode_to_vec()), false)
        .unwrap();
    let mut body = response.await.unwrap().into_body();
    // Withhold window updates after the first byte of the creation response.
    assert_eq!(
        timeout(Duration::from_secs(5), body.data())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .len(),
        1
    );
    for _ in 0..=1024 {
        let _: PutResponse = call(addr, "KV/Put", put.clone()).await;
    }
    let trailers = timeout(Duration::from_secs(5), body.trailers())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(trailers["grpc-status"], "8");
    assert_eq!(trailers["grpc-message"], "watch queue full");
}

#[path = "support/s3.rs"]
mod s3;

fn s3_node(c: &Cluster, endpoint: &str, extra: &[&str]) -> Node {
    let addr = &c.addrs[0];
    Node(
        Command::new(env!("CARGO_BIN_EXE_etcd-plus"))
            .current_dir(c.dir.path())
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .args([
                "--shards",
                "1",
                "--listen-client",
                addr,
                "--listen-peer",
                &c.addrs[4],
                "--stats-addr",
                &c.addrs[8],
                "--s3-endpoint",
                endpoint,
                "--s3-bucket",
                "bucket",
            ])
            .args(extra)
            .spawn()
            .unwrap(),
    )
}

async fn seed_checkpoint(addr: &str, store: &s3::Store) -> Vec<(usize, i64)> {
    // Start the write interval after the initial topology checkpoint.
    timeout(Duration::from_secs(10), async {
        while store.puts.load(Ordering::SeqCst) == 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let mut expected = Vec::new();
    for i in 1..=20 {
        let put: PutResponse = call(
            addr,
            "KV/Put",
            PutRequest {
                key: key(i),
                value: vec![i as u8],
                ..Default::default()
            },
        )
        .await;
        expected.push((i, put.header.unwrap().revision));
    }
    expected
}

async fn check_checkpoint_metrics(stats: &str, snapshot: &std::path::Path) -> bool {
    timeout(Duration::from_secs(8), async {
        loop {
            if snapshot.exists() {
                let m = get(TcpStream::connect(stats).await.unwrap(), "/metrics").await;
                let leader = m.lines().any(|l| l == "etcd_plus_leader_shards 1");
                let uploaded = m
                    .lines()
                    .any(|l| l == r#"etcd_plus_s3_checkpoints_total{result="ok"} 2"#);
                if !leader {
                    assert!(m
                        .lines()
                        .any(|l| l == r#"etcd_plus_s3_checkpoints_total{result="ok"} 0"#));
                    return false;
                }
                if uploaded {
                    return true;
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn restore_s3_checkpoint_on_clean_node() {
    let (endpoint, store) = s3::start().await;
    let c = Cluster::new(false);
    let addr = &c.addrs[0];
    let node = s3_node(&c, &endpoint, &["--checkpoint-interval", "20"]);
    let expected = seed_checkpoint(addr, &store).await;
    assert!(check_checkpoint_metrics(&c.addrs[8], &c.dir.path().join("data/snap/0.snap")).await);
    assert_eq!(store.puts.load(Ordering::SeqCst), 2);
    drop(node);
    fs::remove_dir_all(c.dir.path().join("data")).unwrap();
    let node = s3_node(&c, &endpoint, &["--s3-restore"]);
    for (i, rev) in expected {
        let kv = read(addr, i).await;
        assert_eq!(kv.key, key(i));
        assert_eq!(kv.value, [i as u8]);
        assert_eq!((kv.create_revision, kv.mod_revision), (rev, rev));
    }
    let _: PutResponse = call(
        addr,
        "KV/Put",
        PutRequest {
            key: key(1),
            value: b"local".to_vec(),
            ..Default::default()
        },
    )
    .await;
    drop(node);
    let _node = s3_node(&c, &endpoint, &["--s3-restore"]);
    assert_eq!(read(addr, 1).await.value, b"local");
    assert_eq!(store.gets.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn follower_restores_leader_checkpoint() {
    let (endpoint, store) = s3::start().await;
    let mut c = Cluster::with_capacity(false, 3);
    let start = |c: &Cluster, id, restore| {
        let mut cmd = c.command(id, false, "1");
        cmd.env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .args([
                "--s3-endpoint",
                &endpoint,
                "--s3-bucket",
                "bucket",
                "--checkpoint-interval",
                "20",
            ]);
        if restore {
            cmd.arg("--s3-restore");
        }
        Node(cmd.spawn().unwrap())
    };
    for id in 1..=3 {
        c.nodes[id - 1] = Some(start(&c, id, false));
    }
    seed_checkpoint(&c.addrs[0], &store).await;
    let mut followers = vec![];
    for id in 1..=3 {
        let snapshot = c.dir.path().join(format!("node{id}/snap/0.snap"));
        if !check_checkpoint_metrics(&c.addrs[6 + id - 1], &snapshot).await {
            followers.push(id);
        }
    }
    assert_eq!(followers.len(), 2);
    assert_eq!(store.puts.load(Ordering::SeqCst), 2);
    let id = followers[0];
    // With both peers offline a local read can only succeed from S3.
    for peer in 1..=3 {
        c.stop(peer);
    }
    fs::remove_dir_all(c.dir.path().join(format!("node{id}"))).unwrap();
    let _node = start(&c, id, true);
    let local: RangeResponse = call(
        &c.addrs[id - 1],
        "KV/Range",
        RangeRequest {
            key: key(1),
            serializable: true,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(local.kvs[0].value, [1]);
    assert_eq!(store.gets.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn idle_pack_and_range_reads() {
    let (endpoint, store) = s3::start().await;
    let c = Cluster::new(false);
    let addr = &c.addrs[0];
    let _node = s3_node(&c, &endpoint, &["--cold-idle-sec", "1"]);
    let txn = TxnRequest {
        success: (1..=2)
            .map(|i| RequestOp {
                request_put: Some(PutRequest {
                    key: key(i),
                    value: vec![i as u8],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let _: TxnResponse = call(addr, "KV/Txn", txn).await;
    timeout(Duration::from_secs(8), async {
        loop {
            let m = get(TcpStream::connect(&c.addrs[8]).await.unwrap(), "/metrics").await;
            if m.contains("etcd_plus_cold_keyspaces 2") {
                assert!(m.contains("etcd_plus_cold_evictions_total 2"));
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(store.puts.load(Ordering::SeqCst), 2);
    let (a, b) = tokio::join!(read(addr, 1), read(addr, 1));
    assert_eq!(a, b);
    assert_eq!(a.value, [1]);
    assert_eq!(store.gets.load(Ordering::SeqCst), 1);
    assert_eq!(read(addr, 2).await.value, [2]);
    let m = get(TcpStream::connect(&c.addrs[8]).await.unwrap(), "/metrics").await;
    assert!(m.contains("etcd_plus_cold_keyspaces 0"));
    assert!(m.contains("etcd_plus_cold_rehydrations_total 2"));
}
