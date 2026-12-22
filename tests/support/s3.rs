use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        Arc,
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

#[derive(Default)]
pub struct Store {
    pub gets: AtomicUsize,
    pub puts: AtomicUsize,
    pub corrupt: AtomicBool,
}

pub async fn start() -> (String, Arc<Store>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let store = Arc::new(Store::default());
    let stats = store.clone();
    tokio::spawn(async move {
        let mut packs = HashMap::new();
        loop {
            let mut stream = BufReader::new(listener.accept().await.unwrap().0);
            let mut request = String::new();
            stream.read_line(&mut request).await.unwrap();
            let mut fields = request.split_whitespace();
            let method = fields.next().unwrap();
            let path = fields.next().unwrap();
            let mut len = 0;
            let mut range = None;
            loop {
                let mut field = String::new();
                stream.read_line(&mut field).await.unwrap();
                if field.trim().is_empty() {
                    break;
                }
                if let Some(n) = field.strip_prefix("Content-Length: ") {
                    len = n.trim().parse().unwrap()
                }
                if let Some(r) = field.strip_prefix("range:bytes=") {
                    let (a, b) = r.trim().split_once('-').unwrap();
                    range = Some(a.parse::<usize>().unwrap()..=b.parse::<usize>().unwrap());
                }
            }
            let (status, data) = if method == "PUT" {
                if path != "/bucket" {
                    assert!(
                        path.starts_with("/bucket/cold/node-1/shard-0/pack-")
                            && path.ends_with(".bin")
                    );
                    let mut data = vec![0; len];
                    stream.read_exact(&mut data).await.unwrap();
                    assert!(packs.insert(path.to_string(), data).is_none());
                    stats.puts.fetch_add(1, SeqCst);
                }
                (200, vec![])
            } else {
                assert_eq!(method, "GET");
                stats.gets.fetch_add(1, SeqCst);
                let mut data = packs[path][range.unwrap()].to_vec();
                if stats.corrupt.swap(false, SeqCst) {
                    data[0] ^= 1
                }
                (206, data)
            };
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\n\r\n",
                        data.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            stream.write_all(&data).await.unwrap();
        }
    });
    (endpoint, store)
}
