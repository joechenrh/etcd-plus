use crate::metrics;
use crate::{multiraft::*, pb::*, shard::*};
use bytes::{Bytes, BytesMut};
use h2::{RecvStream, SendStream};
use http::{HeaderMap, Response};
use prost::Message;
use std::sync::Arc;
use std::{sync::atomic::Ordering::Relaxed, time::Instant};
use tokio::net::TcpListener;
fn decode<T: Message + Default>(data: Bytes) -> Result<T, Error> {
    T::decode(data).map_err(|_| invalid("invalid protobuf"))
}

async fn rpc(e: &Engine, path: &str, b: Bytes) -> Reply {
    let mut op = RequestOp::default();
    match path {
        "/etcdserverpb.KV/Range" => op.request_range = Some(decode(b)?),
        "/etcdserverpb.KV/Put" => op.request_put = Some(decode(b)?),
        "/etcdserverpb.KV/DeleteRange" => op.request_delete_range = Some(decode(b)?),
        "/etcdserverpb.KV/Txn" => op.request_txn = Some(decode(b)?),
        "/etcdserverpb.KV/Compact" => {
            return e.compact(decode::<CompactionRequest>(b)?.revision).await
        }
        "/etcdserverpb.Lease/LeaseGrant" => return Ok(e.grant(decode(b)?)?.encode_to_vec()),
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
                Ok(v) if !renew => return Ok(v),
                Ok(v) => LeaseTimeToLiveResponse::decode(v.as_slice()).unwrap().ttl,
                Err((5, _)) => -1,
                Err(err) => return Err(err),
            };
            return Ok(if renew {
                LeaseKeepAliveResponse {
                    id,
                    ttl: ttl.max(0),
                    header: header(1),
                }
                .encode_to_vec()
            } else {
                LeaseTimeToLiveResponse {
                    id,
                    ttl,
                    header: header(1),
                    ..Default::default()
                }
                .encode_to_vec()
            });
        }
        "/etcdserverpb.Lease/LeaseLeases" => {
            decode::<LeaseLeasesRequest>(b)?;
            return e.list().await;
        }
        "/etcdserverpb.Cluster/MemberList" => {
            decode::<MemberListRequest>(b)?;
            return Ok(MemberListResponse {
                header: header(1),
                members: e.members(),
            }
            .encode_to_vec());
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
            return Ok(MemberAddResponse {
                header: header(1),
                member: members.iter().find(|m| m.id == id).cloned(),
                members,
            }
            .encode_to_vec());
        }
        "/etcdserverpb.Cluster/MemberRemove" => {
            let id = decode::<MemberRemoveRequest>(b)?.id;
            e.change_member(MemberChange::Remove(id)).await?;
            return Ok(MemberListResponse {
                header: header(1),
                members: e.members(),
            }
            .encode_to_vec());
        }
        "/etcdserverpb.Maintenance/Alarm" if decode::<AlarmRequest>(b.clone())?.action == 0 => {
            return Ok(AlarmResponse {
                header: header(1),
                alarms: vec![],
            }
            .encode_to_vec())
        }
        _ => return Err((12, "unknown method".into())),
    }
    e.execute(op).await
}

async fn next(stream: &mut RecvStream, buf: &mut BytesMut) -> Result<Option<Bytes>, Error> {
    loop {
        if let Some(b) = decode_frame(buf).map_err(invalid)? {
            return Ok(Some(b));
        }
        let Some(data) = stream.data().await else {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err(invalid("truncated frame"))
            };
        };
        let b = data.map_err(|_| invalid("stream reset"))?;
        stream
            .flow_control()
            .release_capacity(b.len())
            .map_err(|_| invalid("stream closed"))?;
        buf.extend_from_slice(&b)
    }
}

async fn write(out: &mut SendStream<Bytes>, data: &[u8]) -> Result<(), Error> {
    let mut b = frame(data);
    while !b.is_empty() {
        out.reserve_capacity(b.len());
        let Some(Ok(n)) = std::future::poll_fn(|cx| out.poll_capacity(cx)).await else {
            return Err(invalid("closed"));
        };
        out.send_data(b.split_to(n.min(b.len())), false)
            .map_err(|_| invalid("closed"))?;
    }
    Ok(())
}

struct Watches<'a> {
    e: &'a Engine,
    tx: Sink,
    id: i64,
}

impl Drop for Watches<'_> {
    fn drop(&mut self) {
        metrics::WATCHES.fetch_sub(1, Relaxed);
        for s in &self.e.states {
            s.write().unwrap().cancel(&self.tx, -1)
        }
    }
}

impl Watches<'_> {
    async fn handle(&mut self, q: WatchRequest) -> Result<(), Error> {
        if let Some(mut w) = q.create_request {
            if w.watch_id == 0 {
                self.id += 1;
                w.watch_id = self.id
            }
            let cross = w.key.starts_with(ROOT)
                && spans_multiple_shards(&w.key, &w.range_end)
                && self.e.states.len() > 1;
            if cross && w.start_revision == 0 {
                let mut states: Vec<_> = self.e.states.iter().map(|s| s.write().unwrap()).collect();
                for (i, s) in states.iter_mut().enumerate() {
                    s.watch(w.clone(), self.tx.clone(), i == 0, true)
                }
            } else {
                let i = shard_for_key(&w.key, self.e.states.len());
                loop {
                    if w.start_revision > 0 {
                        self.e.ensure_hot_for_watch(i, &w).await?;
                    }
                    let mut state = self.e.states[i].write().unwrap();
                    if state.cold_targets_for_watch(&w).is_empty() {
                        state.watch(w, self.tx.clone(), true, cross);
                        break;
                    }
                }
            }
        } else {
            let mut r = WatchResponse {
                watch_id: -1,
                header: header(self.e.states[0].read().unwrap().rev),
                ..Default::default()
            };
            if let Some(c) = q.cancel_request {
                for s in &self.e.states {
                    s.write().unwrap().cancel(&self.tx, c.watch_id)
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
        let mut watches = Watches { e, tx, id: 0 };
        let stream = async {
            loop {
                tokio::select! {
                    msg = next(&mut input, &mut buf) => {
                        let Some(b) = msg? else { return Ok(()) };
                        watches.handle(decode(b)?).await?
                    },
                    Some(r) = rx.recv() => write(out, &r.encode()).await?
                }
            }
        };
        // Overflow must interrupt a write blocked on HTTP/2 flow control.
        return tokio::select! {
            biased;
            _ = overflow.notified() => Err((8, "watch queue full".into())),
            result = stream => result,
        };
    }
    while let Some(b) = next(&mut input, &mut buf).await? {
        let start = Instant::now();
        let result = rpc(e, path, b).await;
        if path.ends_with("/LeaseKeepAlive") {
            metrics::observe_rpc(path, start, result.as_ref().err().map_or(0, |e| e.0));
        }
        write(out, &result?).await?;
        if !path.ends_with("KeepAlive") {
            break;
        }
    }
    Ok(())
}

pub async fn serve(listener: TcpListener, e: Arc<Engine>) {
    loop {
        let (socket, _) = listener.accept().await.unwrap();

        let e = e.clone();
        tokio::spawn(async move {
            let Ok(socket) = e.cfg.client_tls.accept(socket).await else {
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
                        trailers.insert("grpc-message", msg.parse().unwrap());
                    }
                    let _ = out.send_trailers(trailers);
                });
            }
        });
    }
}
