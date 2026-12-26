use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        Arc, Mutex,
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

#[derive(Default)]
pub struct Store {
    pub range_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    pub active_ranges: AtomicUsize,
    pub peak_ranges: AtomicUsize,
    pub gets: AtomicUsize,
    pub puts: AtomicUsize,
    pub corrupt: AtomicBool,
    pub parts: AtomicUsize,
    pub aborts: AtomicUsize,
    pub fail_part: AtomicBool,
    pub connections: AtomicUsize,
    pub slow_down: AtomicBool,
    pub bucket_conflict: Mutex<Option<&'static str>>,
    objects: Mutex<HashMap<String, Vec<u8>>>,
    uploads: Mutex<HashMap<String, Vec<u8>>>,
}

pub async fn start() -> (String, Arc<Store>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let store = Arc::new(Store::default());
    let stats = store.clone();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            stats.connections.fetch_add(1, SeqCst);
            tokio::spawn(serve(socket, stats.clone()));
        }
    });
    (endpoint, store)
}

async fn serve(socket: TcpStream, stats: Arc<Store>) {
    let mut stream = BufReader::new(socket);
    loop {
        let mut request = String::new();
        if stream.read_line(&mut request).await.unwrap() == 0 {
            return;
        }
        let mut fields = request.split_whitespace();
        let method = fields.next().unwrap();
        let target = fields.next().unwrap();
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let mut len = 0;
        let mut range = None;
        let mut signed = false;
        loop {
            let mut field = String::new();
            stream.read_line(&mut field).await.unwrap();
            if field.trim().is_empty() {
                break;
            }
            let (name, value) = field.split_once(':').unwrap();
            let value = value.trim();
            match name.to_ascii_lowercase().as_str() {
                "content-length" => len = value.parse().unwrap(),
                "authorization" => signed = value.starts_with("AWS4-HMAC-SHA256 "),
                "range" => {
                    let (a, b) = value
                        .strip_prefix("bytes=")
                        .unwrap()
                        .split_once('-')
                        .unwrap();
                    range = Some(a.parse::<usize>().unwrap()..=b.parse::<usize>().unwrap());
                }
                _ => {}
            }
        }
        assert!(signed);
        let mut body = vec![0; len];
        stream.read_exact(&mut body).await.unwrap();
        let mut headers = String::new();
        let range_get = method == "GET" && range.is_some();
        let (status, data) = match (method, query) {
            ("PUT", "") if path == "/bucket" => match *stats.bucket_conflict.lock().unwrap() {
                Some(code) => (
                    409,
                    format!("<Error><Code>{code}</Code></Error>").into_bytes(),
                ),
                None => (200, vec![]),
            },
            ("PUT", "") if stats.slow_down.swap(false, SeqCst) => {
                (503, b"<Error><Code>SlowDown</Code></Error>".to_vec())
            }
            ("POST", "uploads=") => {
                stats.uploads.lock().unwrap().insert(path.into(), vec![]);
                (200, b"<InitiateMultipartUploadResult><UploadId>test</UploadId></InitiateMultipartUploadResult>".to_vec())
            }
            ("PUT", q) if q.contains("uploadId=test") => {
                stats.parts.fetch_add(1, SeqCst);
                if stats.fail_part.load(SeqCst) {
                    (400, vec![])
                } else {
                    stats
                        .uploads
                        .lock()
                        .unwrap()
                        .get_mut(path)
                        .unwrap()
                        .extend(body);
                    (200, vec![])
                }
            }
            ("DELETE", "uploadId=test") => {
                stats.uploads.lock().unwrap().remove(path).unwrap();
                stats.aborts.fetch_add(1, SeqCst);
                (204, vec![])
            }
            ("PUT", "") | ("POST", "uploadId=test") => {
                let (object, response) = if method == "POST" {
                    (stats.uploads.lock().unwrap().remove(path).unwrap(),
                    br#"<CompleteMultipartUploadResult><ETag>"test"</ETag></CompleteMultipartUploadResult>"#.to_vec())
                } else {
                    (body, vec![])
                };
                let previous = stats.objects.lock().unwrap().insert(path.into(), object);
                let checkpoint = path
                    .strip_prefix("/bucket/checkpoints/shard-")
                    .and_then(|s| s.strip_suffix("/latest.snap"))
                    .is_some_and(|id| id.parse::<usize>().is_ok());
                if !checkpoint && !path.starts_with("/bucket/test%20prefix/") {
                    assert!(
                        path.starts_with("/bucket/cold/node-1/shard-0/pack-")
                            && path.ends_with(".bin")
                    );
                    assert!(previous.is_none());
                }
                stats.puts.fetch_add(1, SeqCst);
                (200, response)
            }
            ("DELETE", "") => {
                stats.objects.lock().unwrap().remove(path);
                (204, vec![])
            }
            ("GET", "") => {
                stats.gets.fetch_add(1, SeqCst);
                if range_get {
                    let active = stats.active_ranges.fetch_add(1, SeqCst) + 1;
                    stats.peak_ranges.fetch_max(active, SeqCst);
                    let gate = stats.range_gate.lock().unwrap().clone();
                    if let Some(gate) = gate {
                        gate.acquire().await.unwrap().forget();
                    }
                }
                let objects = stats.objects.lock().unwrap();
                let (status, mut data) = match (objects.get(path), range) {
                    (Some(data), Some(range)) => {
                        headers = format!(
                            "Content-Range: bytes {}-{}/{}\r\n",
                            range.start(),
                            range.end(),
                            data.len()
                        );
                        (206, data[range].to_vec())
                    }
                    (Some(data), None) => (200, data.clone()),
                    (None, _) => (404, vec![]),
                };
                if stats.corrupt.swap(false, SeqCst) {
                    data[0] ^= 1
                }
                (status, data)
            }
            _ => panic!("unexpected S3 request {request}"),
        };
        let reason = if status == 204 { "No Content" } else { "OK" };
        stream.write_all(format!(
            "HTTP/1.1 {status} {reason}\r\n{headers}ETag: \"test\"\r\nLast-Modified: Mon, 01 Jan 2024 00:00:00 GMT\r\nContent-Length: {}\r\n\r\n",data.len()
        ).as_bytes()).await.unwrap();
        stream.write_all(&data).await.unwrap();
        if range_get {
            stats.active_ranges.fetch_sub(1, SeqCst);
        }
    }
}
