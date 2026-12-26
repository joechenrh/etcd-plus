use crate::metrics;
use crate::{
    multiraft::{Engine, MemberChange},
    pb::*,
    shard::{header, invalid, status, Command, Error, Sink},
};
use bytes::{Bytes, BytesMut};
use h2::{RecvStream, SendStream};
use http::{HeaderMap, HeaderValue, Response};
use prost::Message;
use std::collections::HashMap;
use std::sync::Arc;
use std::{sync::atomic::Ordering::Relaxed, time::Instant};
use tokio::net::TcpListener;
fn decode<T: Message + Default>(data: Bytes) -> Result<T, Error> {
    T::decode(data).map_err(|_| invalid("invalid protobuf"))
}

fn grpc_message(msg: &str) -> HeaderValue {
    msg.parse()
        .unwrap_or_else(|_| HeaderValue::from_static("internal error"))
}

#[test]
fn multiline_grpc_message_is_safe() {
    assert_eq!(
        grpc_message("storage error\r\ninvalid header"),
        "internal error"
    );
}

fn frame_message(msg: &impl Message) -> Bytes {
    let mut buf = BytesMut::new();
    append_frame(&mut buf, msg);
    buf.freeze()
}

async fn rpc(e: &Engine, path: &str, b: Bytes) -> Result<Bytes, Error> {
    let mut op = RequestOp::default();
    match path {
        "/etcdserverpb.KV/Range" => op.request_range = Some(decode(b)?),
        "/etcdserverpb.KV/Put" => op.request_put = Some(decode(b)?),
        "/etcdserverpb.KV/DeleteRange" => op.request_delete_range = Some(decode(b)?),
        "/etcdserverpb.KV/Txn" => op.request_txn = Some(decode(b)?),
        "/etcdserverpb.KV/Compact" => {
            return e
                .compact(decode::<CompactionRequest>(b)?.revision)
                .await
                .map(|v| frame(&v))
        }
        "/etcdserverpb.Lease/LeaseGrant" => return Ok(frame_message(&e.grant(decode(b)?)?)),
        "/etcdserverpb.Lease/LeaseRevoke" => {
            return e
                .lease(
                    Command {
                        revoke: vec![decode::<LeaseRevokeRequest>(b)?.id],
                        ..Default::default()
                    },
                    false,
                )
                .await
                .map(|v| frame(&v))
        }
        "/etcdserverpb.Lease/LeaseKeepAlive" | "/etcdserverpb.Lease/LeaseTimeToLive" => {
            let renew = path.ends_with("Alive");
            let q = if renew {
                LeaseTimeToLiveRequest {
                    id: decode::<LeaseKeepAliveRequest>(b)?.id,
                    keys: false,
                }
            } else {
                decode(b)?
            };
            let id = q.id;
            let result = e
                .lease(
                    Command {
                        lookup: Some(q),
                        renew,
                        ..Default::default()
                    },
                    false,
                )
                .await;
            let ttl = match result {
                Ok(v) if !renew => return Ok(frame(&v)),
                Ok(v) => LeaseTimeToLiveResponse::decode(v.as_slice()).unwrap().ttl,
                Err((status::NOT_FOUND, _)) => -1,
                Err(err) => return Err(err),
            };
            return Ok(if renew {
                frame_message(&LeaseKeepAliveResponse {
                    id,
                    ttl: ttl.max(0),
                    header: header(1),
                })
            } else {
                frame_message(&LeaseTimeToLiveResponse {
                    id,
                    ttl,
                    header: header(1),
                    ..Default::default()
                })
            });
        }
        "/etcdserverpb.Lease/LeaseLeases" => {
            decode::<LeaseLeasesRequest>(b)?;
            return e.list().await.map(|v| frame(&v));
        }
        "/etcdserverpb.Cluster/MemberList" => {
            decode::<MemberListRequest>(b)?;
            return Ok(frame_message(&MemberListResponse {
                header: header(1),
                members: e.members(),
            }));
        }
        "/etcdserverpb.Cluster/MemberAdd" => {
            let q = decode::<MemberAddRequest>(b)?;
            if q.is_learner || q.peer_urls.len() != 1 {
                return Err(invalid("expected one voter peer URL"));
            }
            let uri = q.peer_urls[0]
                .parse::<http::Uri>()
                .map_err(|_| invalid("invalid peer URL"))?;
            if !matches!(uri.scheme_str(), Some("http" | "https"))
                || uri.host().is_none_or(str::is_empty)
                || uri.port_u16().unwrap_or(0) == 0
                || uri.path() != "/"
                || uri.query().is_some()
                || q.peer_urls[0].contains(['@', '#'])
            {
                return Err(invalid("invalid peer URL"));
            }
            let id = e
                .change_member(MemberChange::Add(uri.authority().unwrap().to_string()))
                .await?;
            let members = e.members();
            return Ok(frame_message(&MemberAddResponse {
                header: header(1),
                member: members.iter().find(|m| m.id == id).cloned(),
                members,
            }));
        }
        "/etcdserverpb.Cluster/MemberRemove" => {
            let id = decode::<MemberRemoveRequest>(b)?.id;
            e.change_member(MemberChange::Remove(id)).await?;
            return Ok(frame_message(&MemberListResponse {
                header: header(1),
                members: e.members(),
            }));
        }
        "/etcdserverpb.Maintenance/Alarm" if decode::<AlarmRequest>(b.clone())?.action == 0 => {
            return Ok(frame_message(&AlarmResponse {
                header: header(1),
                alarms: vec![],
            }))
        }
        _ => return Err((status::UNIMPLEMENTED, "unknown method".into())),
    }
    e.execute(op).await.map(|v| frame(&v))
}

fn canceled(s: &str) -> Error {
    (status::CANCELED, s.into())
}

async fn next(
    stream: &mut RecvStream,
    buf: &mut BytesMut,
    limit: usize,
) -> Result<Option<Bytes>, Error> {
    loop {
        if let Some(b) =
            decode_frame(buf, limit).map_err(|msg| (status::INVALID_ARGUMENT, msg.into()))?
        {
            return Ok(Some(b));
        }
        let Some(data) = stream.data().await else {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err(invalid("truncated frame"))
            };
        };
        let b = data.map_err(|_| canceled("stream reset"))?;
        stream
            .flow_control()
            .release_capacity(b.len())
            .map_err(|_| canceled("stream closed"))?;
        buf.extend_from_slice(&b)
    }
}

async fn write_bytes(out: &mut SendStream<Bytes>, mut b: Bytes) -> Result<(), Error> {
    while !b.is_empty() {
        out.reserve_capacity(b.len());
        let Some(Ok(n)) = std::future::poll_fn(|cx| out.poll_capacity(cx)).await else {
            return Err(canceled("closed"));
        };
        out.send_data(b.split_to(n.min(b.len())), false)
            .map_err(|_| canceled("closed"))?;
    }
    Ok(())
}

struct Watches<'a> {
    e: &'a Engine,
    tx: Sink,
    id: i64,
    watches: HashMap<i64, Vec<usize>>,
}

impl Drop for Watches<'_> {
    fn drop(&mut self) {
        metrics::WATCHES.fetch_sub(1, Relaxed);
        self.e.watch_cancel(&self.active_shards(), &self.tx, None);
    }
}

impl Watches<'_> {
    fn active_shards(&self) -> Vec<usize> {
        let mut shards: Vec<_> = self.watches.values().flatten().copied().collect();
        shards.sort_unstable();
        shards.dedup();
        shards
    }

    async fn handle(&mut self, q: WatchRequest) -> Result<(), Error> {
        if let Some(mut w) = q.create_request {
            if w.watch_id == 0 {
                self.id += 1;
                while self.watches.contains_key(&self.id) {
                    self.id += 1;
                }
                w.watch_id = self.id
            }
            let id = w.watch_id;
            let shards = self.e.watch_create(w, self.tx.clone()).await?;
            if !shards.is_empty() {
                self.watches.entry(id).or_default().extend(shards);
            }
        } else {
            let mut r = WatchResponse {
                watch_id: -1,
                header: header(self.e.watch_progress(&self.active_shards())),
                ..Default::default()
            };
            if let Some(c) = q.cancel_request {
                if let Some(shards) = self.watches.remove(&c.watch_id) {
                    self.e.watch_cancel(&shards, &self.tx, Some(c.watch_id));
                }
                r.watch_id = c.watch_id;
                r.canceled = true
            }
            self.tx.send(r);
        }
        Ok(())
    }
}

async fn run(
    e: &Engine,
    path: &str,
    mut input: RecvStream,
    out: &mut SendStream<Bytes>,
) -> Result<(), Error> {
    let mut buf = BytesMut::new();
    if path == "/etcdserverpb.Watch/Watch" {
        let (tx, mut rx) = Sink::channel();
        let overflow = tx.overflow.clone();
        metrics::WATCHES.fetch_add(1, Relaxed);
        let mut watches = Watches {
            e,
            tx,
            id: 0,
            watches: HashMap::new(),
        };
        let stream = async {
            loop {
                tokio::select! {
                    msg = next(&mut input, &mut buf, e.max_request_bytes()) => {
                        let Some(b) = msg? else { return Ok(()) };
                        watches.handle(decode(b)?).await?
                    },
                    Some(r) = rx.recv() => {
                        let mut batch = BytesMut::new();
                        r.encode_into(&mut batch);
                        for _ in 1..16 {
                            if batch.len() >= 64 << 10 {
                                break;
                            }
                            let Ok(next) = rx.try_recv() else { break };
                            next.encode_into(&mut batch);
                        }
                        write_bytes(out, batch.freeze()).await?;
                    }
                }
            }
        };
        // Overflow must interrupt a write blocked on HTTP/2 flow control.
        return tokio::select! {
            biased;
            _ = overflow.notified() => Err((status::RESOURCE_EXHAUSTED, "watch queue full".into())),
            result = stream => result,
        };
    }
    while let Some(b) = next(&mut input, &mut buf, e.max_request_bytes()).await? {
        let start = Instant::now();
        let result = rpc(e, path, b).await;
        if path.ends_with("/LeaseKeepAlive") {
            metrics::observe_rpc(path, start, result.as_ref().err().map_or(0, |e| e.0));
        }
        write_bytes(out, result?).await?;
        if !path.ends_with("KeepAlive") {
            break;
        }
    }
    Ok(())
}

pub async fn serve(listener: TcpListener, e: Arc<Engine>, tls: crate::tls::Tls) {
    loop {
        let (socket, _) = listener.accept().await.unwrap();

        let e = e.clone();
        let tls = tls.clone();
        tokio::spawn(async move {
            let Ok(socket) = tls.accept(socket).await else {
                return;
            };
            let Ok(mut conn) = h2::server::Builder::new()
                .max_concurrent_streams(1024)
                .initial_window_size(256 << 10)
                // h2 sizes its small DATA frame budget from the connection window.
                .initial_connection_window_size(4 << 20)
                .handshake(socket)
                .await
            else {
                return;
            };
            while let Some(Ok((req, mut respond))) = conn.accept().await {
                let e = e.clone();
                tokio::spawn(async move {
                    let Ok(mut out) = respond.send_response(
                        Response::builder()
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap(),
                        false,
                    ) else {
                        return;
                    };
                    let (parts, input) = req.into_parts();
                    let mut trailers = HeaderMap::new();
                    let start = Instant::now();
                    let (code, msg) = run(&e, parts.uri.path(), input, &mut out)
                        .await
                        .err()
                        .unwrap_or_default();
                    if !parts.uri.path().ends_with("/LeaseKeepAlive") {
                        metrics::observe_rpc(parts.uri.path(), start, code);
                    }
                    trailers.insert("grpc-status", (code as u16).into());
                    if code != 0 {
                        trailers.insert("grpc-message", grpc_message(&msg));
                    }
                    let _ = out.send_trailers(trailers);
                });
            }
        });
    }
}

#[tokio::test]
async fn dropping_watch_skips_unrelated_shard() {
    let dir = tempfile::tempdir().unwrap();
    let e = crate::multiraft::tests::watch_engine(dir.path(), 2).await;
    let (tx, mut rx) = Sink::channel();
    metrics::WATCHES.fetch_add(1, Relaxed);
    let mut watches = Watches {
        e: &e,
        tx,
        id: 0,
        watches: HashMap::new(),
    };
    let key = b"/keyspaces/tidb/b/key";
    let i = crate::shard::shard_for_key(key, e.shard_count());
    watches
        .handle(WatchRequest {
            create_request: Some(WatchCreateRequest {
                key: key.to_vec(),
                watch_id: 1,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    rx.try_recv().unwrap();
    assert!(!rx.is_closed());
    watches
        .handle(WatchRequest {
            create_request: Some(WatchCreateRequest {
                key: b"control".to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    rx.try_recv().unwrap();
    assert!(watches.watches.contains_key(&2));
    assert_eq!(watches.active_shards(), [0, 1]);
    watches
        .handle(WatchRequest {
            cancel_request: Some(WatchCancelRequest { watch_id: 2 }),
            ..Default::default()
        })
        .await
        .unwrap();
    rx.try_recv().unwrap();
    assert_eq!(watches.active_shards(), [i]);
    watches
        .handle(WatchRequest {
            progress_request: Some(WatchProgressRequest {}),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut buf = BytesMut::new();
    rx.try_recv().unwrap().encode_into(&mut buf);
    let progress = WatchResponse::decode(&buf[5..]).unwrap();
    assert_eq!(progress.header.unwrap().revision, e.watch_progress(&[i]));

    std::thread::scope(|scope| {
        let guard = crate::multiraft::tests::lock_shard(&e, 1 - i);
        let (done, finished) = std::sync::mpsc::channel();
        scope.spawn(move || {
            drop(watches);
            done.send(()).unwrap();
        });
        let result = finished.recv_timeout(std::time::Duration::from_secs(3));
        drop(guard);
        result.unwrap();
    });
    assert!(rx.is_closed());
}

#[tokio::test]
async fn oversized_frame_is_rejected_from_header() {
    let (client, server) = tokio::io::duplex(4096);
    let task = tokio::spawn(async move {
        let mut conn = h2::server::handshake(server).await.unwrap();
        let (req, _) = conn.accept().await.unwrap().unwrap();
        next(&mut req.into_body(), &mut BytesMut::new(), 16).await
    });
    let (mut client, conn) = h2::client::handshake(client).await.unwrap();
    tokio::spawn(conn);
    let req = http::Request::post("http://localhost/").body(()).unwrap();
    let (_response, mut body) = client.send_request(req, false).unwrap();
    body.send_data(Bytes::from_static(&[0, 0, 0, 0, 17]), true)
        .unwrap();
    assert_eq!(
        task.await.unwrap(),
        Err((
            status::INVALID_ARGUMENT,
            "request exceeds max-request-bytes".into()
        ))
    );
}
