use http::Uri;
use ring::{digest, hmac};
use rustls::{pki_types::ServerName, ClientConfig, RootCertStore};
use std::{
    fmt::Write,
    io,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};
use tokio_rustls::TlsConnector;

#[derive(Clone, Debug)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}

#[derive(Clone)]
pub struct S3Client {
    cfg: S3Config,
    authority: String,
    host: String,
    port: u16,
    tls: Option<(TlsConnector, ServerName<'static>)>,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

impl S3Client {
    pub fn new(mut cfg: S3Config) -> io::Result<Self> {
        let uri = cfg.endpoint.parse::<Uri>().map_err(io::Error::other)?;
        let https = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => return Err(invalid("expected an HTTP or HTTPS S3 endpoint")),
        };
        let authority = uri.authority().ok_or_else(|| invalid("missing S3 host"))?;
        let host = authority.host();
        let port = match authority.as_str().strip_prefix(host) {
            Some("") => {
                if https {
                    443
                } else {
                    80
                }
            }
            Some(rest) if rest.starts_with(':') => rest[1..].parse().map_err(io::Error::other)?,
            _ => return Err(invalid("invalid S3 authority")),
        };
        if host.is_empty()
            || uri.path() != "/"
            || uri.query().is_some()
            || cfg.endpoint.contains('#')
        {
            return Err(invalid(
                "expected an S3 endpoint with only scheme, host and optional port",
            ));
        }
        if cfg.bucket.is_empty()
            || cfg.bucket.contains('/')
            || cfg.region.is_empty()
            || cfg.access_key.is_empty()
            || cfg.secret_key.is_empty()
            || [&cfg.region, &cfg.access_key]
                .into_iter()
                .chain(cfg.session_token.iter())
                .any(|v| v.bytes().any(|b| !b.is_ascii_graphic()))
        {
            return Err(invalid("invalid S3 bucket, region or credentials"));
        }
        cfg.prefix = cfg.prefix.trim_matches('/').to_owned();
        let host = host.trim_matches(['[', ']']).to_owned();
        let tls = if https {
            let name = ServerName::try_from(host.clone()).map_err(io::Error::other)?;
            let mut roots = RootCertStore::empty();
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            if roots.is_empty() {
                return Err(io::Error::other("no S3 trust roots"));
            }
            let config = ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            Some((TlsConnector::from(Arc::new(config)), name))
        } else {
            None
        };
        Ok(Self {
            cfg,
            authority: authority.to_string(),
            host,
            port,
            tls,
        })
    }

    fn path(&self, key: Option<&str>) -> String {
        let mut path = format!("/{}", self.cfg.bucket);
        if let Some(key) = key {
            if !self.cfg.prefix.is_empty() {
                write!(path, "/{}", self.cfg.prefix).unwrap();
            }
            write!(path, "/{key}").unwrap();
        }
        let mut encoded = String::new();
        for b in path.bytes() {
            if b.is_ascii_alphanumeric() || b"-_.~/".contains(&b) {
                encoded.push(b as char);
            } else {
                write!(encoded, "%{b:02X}").unwrap();
            }
        }
        encoded
    }

    async fn request(
        &self,
        method: &str,
        key: Option<&str>,
        body: &[u8],
        range: Option<String>,
    ) -> io::Result<Response> {
        let path = self.path(key);
        let now = timestamp(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(io::Error::other)?
                .as_secs(),
        );
        let hash = sha256(body);
        let headers = self.headers(&now, &hash, range.as_deref());
        let canonical = headers.canonical(method, &path, &hash);
        let scope = format!("{}/{}/s3/aws4_request", &now[..8], self.cfg.region);
        let signature = self.authorization(
            &headers.names,
            &scope,
            &string_to_sign(&now, &scope, &canonical),
        );
        let request = format!("{method} {path} HTTP/1.1\r\n{}Authorization: {signature}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", headers.lines.replace('\n', "\r\n"), body.len());
        timeout(Duration::from_secs(15), async {
            let tcp = TcpStream::connect((self.host.as_str(), self.port)).await?;
            let mut socket: crate::tls::Socket = match &self.tls {
                Some((connector, name)) => Box::new(connector.connect(name.clone(), tcp).await?),
                None => Box::new(tcp),
            };
            socket.write_all(request.as_bytes()).await?;
            socket.write_all(body).await?;
            socket.flush().await?;
            read_response(BufReader::new(socket)).await
        })
        .await?
    }

    fn headers(&self, now: &str, hash: &str, range: Option<&str>) -> Headers {
        let mut lines = String::new();
        let mut names = String::new();
        for (name, value) in [
            ("host", Some(self.authority.as_str())),
            ("range", range),
            ("x-amz-content-sha256", Some(hash)),
            ("x-amz-date", Some(now)),
            ("x-amz-security-token", self.cfg.session_token.as_deref()),
        ] {
            if let Some(value) = value {
                writeln!(lines, "{name}:{value}").unwrap();
                if !names.is_empty() {
                    names.push(';');
                }
                names.push_str(name);
            }
        }
        Headers { lines, names }
    }

    fn authorization(&self, names: &str, scope: &str, to_sign: &str) -> String {
        let mut key = hmac::Key::new(
            hmac::HMAC_SHA256,
            format!("AWS4{}", self.cfg.secret_key).as_bytes(),
        );
        for part in scope.split('/') {
            key = hmac::Key::new(
                hmac::HMAC_SHA256,
                hmac::sign(&key, part.as_bytes()).as_ref(),
            );
        }
        let signature = hex(hmac::sign(&key, to_sign.as_bytes()).as_ref());
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={names}, Signature={signature}",
            self.cfg.access_key
        )
    }

    #[allow(dead_code)]
    pub async fn ensure_bucket(&self) -> io::Result<()> {
        let response = self.request("PUT", None, &[], None).await?;
        match response.status {
            200 | 204 => Ok(()),
            409 if matches!(
                response.code(),
                Some("BucketAlreadyOwnedByYou" | "BucketAlreadyExists")
            ) =>
            {
                Ok(())
            }
            _ => Err(response.error()),
        }
    }

    #[allow(dead_code)]
    pub async fn put_object(&self, key: &str, body: &[u8]) -> io::Result<()> {
        let response = self.request("PUT", Some(key), body, None).await?;
        match response.status {
            200 | 204 => Ok(()),
            _ => Err(response.error()),
        }
    }

    #[allow(dead_code)]
    pub async fn get_object(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let response = self.request("GET", Some(key), &[], None).await?;
        match response.status {
            200 => Ok(Some(response.body)),
            404 => Ok(None),
            _ => Err(response.error()),
        }
    }

    #[allow(dead_code)]
    pub async fn get_range(&self, key: &str, offset: u64, len: u64) -> io::Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let end = offset
            .checked_add(len - 1)
            .ok_or_else(|| invalid("S3 range overflow"))?;
        let response = self
            .request("GET", Some(key), &[], Some(format!("bytes={offset}-{end}")))
            .await?;
        match response.status {
            200 | 206 if response.body.len() as u64 == len => Ok(response.body),
            200 | 206 => Err(invalid("unexpected S3 range length")),
            _ => Err(response.error()),
        }
    }
}

struct Headers {
    lines: String,
    names: String,
}

impl Headers {
    fn canonical(&self, method: &str, path: &str, hash: &str) -> String {
        format!("{method}\n{path}\n\n{}\n{}\n{hash}", self.lines, self.names)
    }
}

fn string_to_sign(now: &str, scope: &str, canonical: &str) -> String {
    format!(
        "AWS4-HMAC-SHA256\n{now}\n{scope}\n{}",
        sha256(canonical.as_bytes())
    )
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(out, "{b:02x}").unwrap();
    }
    out
}

fn sha256(data: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, data).as_ref())
}

fn timestamp(seconds: u64) -> String {
    // Hinnant's civil_from_days uses March-based years in 400-year eras.
    let days = seconds / 86400 + 719468;
    let day = days % 146097;
    let year = (day - day / 1460 + day / 36524 - day / 146096) / 365;
    let doy = day - (365 * year + year / 4 - year / 100);
    let m = (5 * doy + 2) / 153;
    let d = doy - (153 * m + 2) / 5 + 1;
    let y = days / 146097 * 400 + year + u64::from(m >= 10);
    let month = (m + 2) % 12 + 1;
    format!(
        "{y:04}{month:02}{d:02}T{:02}{:02}{:02}Z",
        seconds / 3600 % 24,
        seconds / 60 % 60,
        seconds % 60
    )
}

struct Response {
    status: u16,
    body: Vec<u8>,
}

impl Response {
    fn code(&self) -> Option<&str> {
        let xml = std::str::from_utf8(&self.body).ok()?;
        Some(xml.split_once("<Code>")?.1.split_once("</Code>")?.0)
    }

    fn error(&self) -> io::Error {
        io::Error::other(format!(
            "S3 HTTP {} {}",
            self.status,
            self.code().unwrap_or("unknown error")
        ))
    }
}

async fn line(reader: &mut (impl AsyncBufReadExt + Unpin)) -> io::Result<String> {
    let mut value = String::new();
    reader.take(16384).read_line(&mut value).await?;
    if !value.ends_with("\r\n") {
        return Err(invalid("invalid or truncated HTTP line"));
    }
    value.truncate(value.len() - 2);
    Ok(value)
}

async fn read_bytes(
    reader: &mut (impl AsyncRead + Unpin),
    body: &mut Vec<u8>,
    len: u64,
) -> io::Result<()> {
    if reader.take(len).read_to_end(body).await? as u64 != len {
        return Err(invalid("truncated HTTP body"));
    }
    Ok(())
}

async fn read_response(mut reader: BufReader<impl AsyncRead + Unpin>) -> io::Result<Response> {
    let status = line(&mut reader)
        .await?
        .split_whitespace()
        .nth(1)
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| invalid("invalid HTTP status"))?;
    let mut length = None;
    let mut chunked = false;
    loop {
        let header = line(&mut reader).await?;
        if header.is_empty() {
            break;
        }
        let (name, value) = header
            .split_once(':')
            .ok_or_else(|| invalid("invalid HTTP header"))?;
        if name.eq_ignore_ascii_case("content-length") {
            length = Some(value.trim().parse().map_err(io::Error::other)?);
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            if !value.trim().eq_ignore_ascii_case("chunked") {
                return Err(invalid("unsupported transfer encoding"));
            }
            chunked = true;
        }
    }
    let mut body = Vec::new();
    if status == 204 {
        return Ok(Response { status, body });
    }
    if chunked {
        loop {
            let size = line(&mut reader).await?;
            let len = u64::from_str_radix(size.split(';').next().unwrap().trim(), 16)
                .map_err(io::Error::other)?;
            if len == 0 {
                while !line(&mut reader).await?.is_empty() {}
                break;
            }
            read_bytes(&mut reader, &mut body, len).await?;
            if !line(&mut reader).await?.is_empty() {
                return Err(invalid("invalid chunk terminator"));
            }
        }
    } else if let Some(len) = length {
        read_bytes(&mut reader, &mut body, len).await?;
    } else {
        reader.read_to_end(&mut body).await?;
    }
    Ok(Response { status, body })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn config(endpoint: String) -> S3Config {
        S3Config {
            endpoint,
            bucket: "bucket".into(),
            prefix: "/a b/".into(),
            region: "us-east-1".into(),
            access_key: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
        }
    }

    #[test]
    fn sigv4_get_object() {
        let client = S3Client::new(config("http://examplebucket.s3.amazonaws.com".into())).unwrap();
        let now = "20130524T000000Z";
        let hash = sha256(b"");
        let headers = client.headers(now, &hash, Some("bytes=0-9"));
        let canonical = headers.canonical("GET", "/test.txt", &hash);
        assert_eq!(
            canonical,
            "GET
/test.txt

host:examplebucket.s3.amazonaws.com
range:bytes=0-9
x-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
x-amz-date:20130524T000000Z

host;range;x-amz-content-sha256;x-amz-date
e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let scope = "20130524/us-east-1/s3/aws4_request";
        let to_sign = string_to_sign(now, scope, &canonical);
        assert_eq!(
            to_sign,
            "AWS4-HMAC-SHA256
20130524T000000Z
20130524/us-east-1/s3/aws4_request
7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972"
        );
        assert_eq!(client.authorization(&headers.names, scope, &to_sign),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41");
    }

    #[test]
    fn utc_dates() {
        assert_eq!(timestamp(0), "19700101T000000Z");
        assert_eq!(timestamp(1709210096), "20240229T123456Z");
    }

    #[tokio::test]
    async fn mock_s3() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut cfg = config(format!("http://{addr}"));
        cfg.session_token = Some("token".into());
        let client = S3Client::new(cfg).unwrap();
        let server = tokio::spawn(async move {
            let put = "PUT /bucket/a%20b/d/%C3%A9%2B%25";
            let get = "GET /bucket/a%20b/d/%C3%A9%2B%25";
            for (request, status, data, chunked, range) in [
                ("PUT /bucket", 204, "", false, false),
                (
                    "PUT /bucket",
                    409,
                    "<Error><Code>BucketAlreadyOwnedByYou</Code></Error>",
                    true,
                    false,
                ),
                (
                    "PUT /bucket",
                    409,
                    "<Code>BucketAlreadyExists</Code>",
                    false,
                    false,
                ),
                ("PUT /bucket", 409, "<Code>Other</Code>", false, false),
                (put, 200, "", false, false),
                (get, 200, "abcdef", true, false),
                ("GET /bucket/a%20b/missing", 404, "", false, false),
                (get, 206, "bcd", false, true),
                (get, 200, "abcdef", false, true),
            ] {
                let mut stream = BufReader::new(listener.accept().await.unwrap().0);
                assert_eq!(
                    line(&mut stream).await.unwrap(),
                    format!("{request} HTTP/1.1")
                );
                let mut headers = String::new();
                loop {
                    let field = line(&mut stream).await.unwrap();
                    if field.is_empty() {
                        break;
                    }
                    writeln!(headers, "{field}").unwrap();
                }
                assert!(headers.contains(&format!("host:{addr}\n")));
                assert!(headers.contains("x-amz-security-token:token\n"));
                assert_eq!(headers.contains("range:bytes=1-3\n"), range);
                let signed_range = if range { "range;" } else { "" };
                assert!(headers.contains(&format!("SignedHeaders=host;{signed_range}x-amz-content-sha256;x-amz-date;x-amz-security-token,")));
                let body = if request == put { "abcdef" } else { "" };
                assert!(headers.contains(&format!("Content-Length: {}\n", body.len())));
                assert!(headers.contains(&format!(
                    "x-amz-content-sha256:{}\n",
                    sha256(body.as_bytes())
                )));
                let mut actual = vec![0; body.len()];
                stream.read_exact(&mut actual).await.unwrap();
                assert_eq!(actual, body.as_bytes());
                let response = if chunked {
                    format!("Transfer-Encoding: chunked\r\n\r\n2;ext=1\r\n{}\r\n{:x}\r\n{}\r\n0\r\n\r\n", &data[..2], data.len()-2, &data[2..])
                } else {
                    format!("Content-Length: {}\r\n\r\n{data}", data.len())
                };
                stream
                    .write_all(format!("HTTP/1.1 {status} Mock\r\n{response}").as_bytes())
                    .await
                    .unwrap();
            }
        });
        client.ensure_bucket().await.unwrap();
        client.ensure_bucket().await.unwrap();
        client.ensure_bucket().await.unwrap();
        assert!(client.ensure_bucket().await.is_err());
        let key = "d/é+%";
        client.put_object(key, b"abcdef").await.unwrap();
        assert_eq!(client.get_object(key).await.unwrap().unwrap(), b"abcdef");
        assert_eq!(client.get_object("missing").await.unwrap(), None);
        assert_eq!(client.get_range(key, 1, 3).await.unwrap(), b"bcd");
        assert!(client.get_range(key, 1, 3).await.is_err());
        server.await.unwrap();
    }
}
