mod grpc;
mod metrics;
mod multiraft;
pub mod pb;
mod s3;
mod shard;
mod tls;
mod wal;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
#[derive(Clone)]
struct Config {
    max_request_bytes: usize,
    checkpoint_interval: usize,
    s3_restore: bool,
    cold_idle_sec: u64,
    cold_max_rehydrate: usize,
    s3: Option<s3::S3Client>,
    join: bool,
    client_tls: tls::Tls,
    peer_tls: tls::Tls,
    id: u64,
    dir: PathBuf,
    peers: BTreeMap<u64, String>,
    clients: BTreeMap<u64, String>,
    shards: usize,
    replication_factor: usize,
    retain: usize,
    quota: usize,
}

fn addresses(raw: String) -> BTreeMap<u64, String> {
    raw.split(',')
        .map(|s| {
            let (id, a) = s.split_once('=').expect("expected id=address");
            (id.parse().unwrap(), a.to_owned())
        })
        .collect()
}

pub fn run_server() {
    let mut args = BTreeMap::new();
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        let a = a.trim_start_matches('-');
        if matches!(a, "join" | "s3-restore") {
            args.insert(a.into(), "true".into());
            continue;
        }
        let (k, v) = a.split_once('=').map_or_else(
            || (a, it.next().expect("missing value")),
            |(k, v)| (k, v.into()),
        );
        args.insert(k.to_owned(), v);
    }
    let mut flag = |key: &str, d: &str| args.remove(key).unwrap_or_else(|| d.into());
    let id = flag("id", "1").parse().unwrap();
    let client = flag("listen-client", "127.0.0.1:23791");
    let peer = flag("listen-peer", "127.0.0.1:23801");
    let stats = flag("stats-addr", "");
    let threads = flag("threads", "2").parse().unwrap();
    let endpoint = flag("s3-endpoint", "");
    let bucket = flag("s3-bucket", "");
    let prefix = flag("s3-prefix", "");
    let region = flag("s3-region", "us-east-1");
    let s3 = if endpoint.is_empty() && bucket.is_empty() {
        None
    } else {
        assert!(
            !endpoint.is_empty() && !bucket.is_empty(),
            "--s3-endpoint and --s3-bucket are required together"
        );
        let credential = |name| std::env::var(name).unwrap_or_default();
        Some(
            s3::S3Client::new(s3::S3Config {
                endpoint,
                bucket,
                prefix,
                region,
                access_key: credential("AWS_ACCESS_KEY_ID"),
                secret_key: credential("AWS_SECRET_ACCESS_KEY"),
                session_token: std::env::var("AWS_SESSION_TOKEN")
                    .ok()
                    .filter(|v| !v.is_empty()),
            })
            .expect("invalid S3 configuration"),
        )
    };
    let mut tls = |prefix: &str| {
        tls::Tls::new(
            prefix,
            flag(&format!("{prefix}-tls-cert"), ""),
            flag(&format!("{prefix}-tls-key"), ""),
            if prefix == "stats" {
                String::new()
            } else {
                flag(&format!("{prefix}-tls-ca"), "")
            },
        )
        .unwrap_or_else(|err| panic!("invalid {prefix} TLS configuration: {err}"))
    };
    let stats_tls = tls("stats");
    let cfg = Config {
        s3,
        client_tls: tls("client"),
        peer_tls: tls("peer"),
        checkpoint_interval: flag("checkpoint-interval", "5000").parse().unwrap(),
        s3_restore: flag("s3-restore", "false").parse().unwrap(),
        cold_idle_sec: flag("cold-idle-sec", "0").parse().unwrap(),
        cold_max_rehydrate: flag("cold-max-rehydrate", "16").parse().unwrap(),
        join: flag("join", "false").parse().unwrap(),
        id,
        dir: flag("data-dir", "data").into(),
        peers: addresses(flag("peers", &format!("{id}={peer}"))),
        clients: addresses(flag("client-peers", &format!("{id}={client}"))),
        replication_factor: flag("replication-factor", "0").parse().unwrap(),
        shards: flag("shards", "16").parse().unwrap(),
        retain: flag("retain-revisions", "1000").parse().unwrap(),
        max_request_bytes: flag("max-request-bytes", "1572864").parse().unwrap(),
        quota: flag("max-inflight-per-ks", "64").parse().unwrap(),
    };
    assert!(
        cfg.cold_idle_sec == 0 || cfg.s3.is_some(),
        "--cold-idle-sec requires S3"
    );
    assert!(
        cfg.cold_max_rehydrate > 0,
        "--cold-max-rehydrate must be positive"
    );
    assert!(
        cfg.checkpoint_interval > 0,
        "--checkpoint-interval must be positive"
    );
    assert!(
        !cfg.s3_restore || cfg.s3.is_some(),
        "--s3-restore requires S3"
    );
    assert!(
        (1..=8 << 20).contains(&cfg.max_request_bytes),
        "--max-request-bytes must be between 1 and 8388608"
    );
    assert!(args.is_empty(), "unknown flags: {args:?}");
    assert!(
        cfg.shards > 0
            && cfg.replication_factor <= cfg.peers.len()
            && cfg.peers.contains_key(&id)
            && cfg.peers.keys().all(|i| (1..=65535).contains(i))
    );
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .unwrap()
        .block_on(run(cfg, client, peer, stats, stats_tls));
}

async fn run(cfg: Config, client: String, peer: String, stats: String, stats_tls: tls::Tls) {
    let listener = TcpListener::bind(client).await.unwrap();
    let client_tls = cfg.client_tls.clone();
    let engine =
        multiraft::Engine::start(Arc::new(cfg), TcpListener::bind(peer).await.unwrap()).await;
    if !stats.is_empty() {
        let server = TcpListener::bind(stats).await.unwrap();
        let engine = engine.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = server.accept().await {
                let engine = engine.clone();
                let tls = stats_tls.clone();
                tokio::spawn(async move {
                    if let Ok(mut stream) = tls.accept(stream).await {
                        let _ = tokio::time::timeout(
                            std::time::Duration::from_secs(30),
                            admin(&engine, &mut stream),
                        )
                        .await;
                    }
                });
            }
        });
    }
    grpc::serve(listener, engine, client_tls).await
}

async fn admin(engine: &multiraft::Engine, stream: &mut tls::Socket) -> std::io::Result<()> {
    use tokio::io::AsyncBufReadExt;
    let mut request = String::new();
    let mut reader = tokio::io::BufReader::new(stream.take(16384));
    while reader.read_line(&mut request).await? != 0 {
        if request.ends_with("\r\n\r\n") {
            break;
        }
    }
    let mut words = request.split_whitespace();
    let mut status = "200 OK";
    let mut content = "application/json";
    let mut extra = String::new();
    let shards = engine.shard_count();
    let body: bytes::Bytes = match (words.next(), words.next()) {
        (Some("GET"), Some("/stats")) => {
            let rss = std::fs::read_to_string("/proc/self/statm")
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<u64>()
                .unwrap()
                * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
            let tasks = tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks();
            let body = format!(r#"{{"goroutines":0,"tasks":{tasks},"rss_bytes":{rss}}}"#);
            body.into()
        }
        (Some("GET"), Some("/metrics")) => {
            content = "text/plain; version=0.0.4";
            metrics::render(engine.leader_count()).into()
        }
        (Some("POST"), Some(path)) if path.split('?').next() == Some("/admin/rebalance") => {
            let param = |name: &str| {
                path.split_once('?')?
                    .1
                    .split('&')
                    .find_map(|p| p.strip_prefix(name))
            };
            let args = || {
                Some((
                    param("shard=")?.parse().ok()?,
                    param("from=")?.parse().ok()?,
                    param("to=")?.parse().ok()?,
                ))
            };
            if let Some((shard, from, to)) = args() {
                match engine.rebalance(shard, from, to).await {
                    Ok((version, voters)) => {
                        format!(r#"{{"shard":{shard},"voters":{voters:?},"version":{version}}}"#)
                            .into()
                    }
                    Err((code, _)) => {
                        status = if code == shard::status::INVALID_ARGUMENT {
                            "400 Bad Request"
                        } else {
                            "503 Service Unavailable"
                        };
                        bytes::Bytes::new()
                    }
                }
            } else {
                status = "400 Bad Request";
                bytes::Bytes::new()
            }
        }
        (Some("GET"), Some("/admin/topology")) => engine.topology_json().into(),
        (Some("GET"), Some("/admin/info")) => format!(r#"{{"shards":{shards}}}"#).into(),
        (Some("GET"), Some(path)) if path.split('?').next() == Some("/admin/snapshot") => {
            content = "application/octet-stream";
            let id = path
                .split_once('?')
                .and_then(|(_, q)| q.split('&').find_map(|s| s.strip_prefix("shard=")))
                .and_then(|s| s.parse::<usize>().ok());
            if let Some(i) = id.filter(|i| *i < shards) {
                match engine.export(i).await {
                    Ok((rev, data)) => {
                        extra = format!("Cache-Control: no-store\r\nX-Meta-Revision: {rev}\r\n");
                        data
                    }
                    Err(_) => {
                        status = "503 Service Unavailable";
                        bytes::Bytes::new()
                    }
                }
            } else {
                status = "400 Bad Request";
                bytes::Bytes::new()
            }
        }
        _ => {
            status = "404 Not Found";
            bytes::Bytes::new()
        }
    };
    let headers = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content}\r\n{extra}\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(headers.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.shutdown().await
}
