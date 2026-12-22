use bytes::Bytes;
use object_store::{
    aws::{AmazonS3Builder, AwsAuthorizer, AwsCredentialProvider},
    client::{HttpClient, HttpConnector, HttpRequestBody, ReqwestConnector},
    path::Path,
    ClientOptions, ObjectStore, ObjectStoreExt, PutPayload, RetryConfig,
};
use std::{io, sync::Arc, time::Duration};
use url::Url;

const MULTIPART_THRESHOLD: usize = 8 << 20;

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
    store: Arc<dyn ObjectStore>,
    prefix: String,
    bucket_url: String,
    region: String,
    credentials: AwsCredentialProvider,
    http: HttpClient,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

// from_env treats exported empty strings as static credentials. In that case
// load the remaining AWS settings without masking web identity or IMDS.
fn aws_builder() -> AmazonS3Builder {
    if ![
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    ]
    .iter()
    .any(|key| std::env::var_os(key).is_some_and(|v| v.is_empty()))
    {
        return AmazonS3Builder::from_env();
    }
    let mut builder = AmazonS3Builder::new();
    for (key, value) in std::env::vars_os() {
        if let (Some(key), Some(value)) = (key.to_str(), value.to_str()) {
            if key.starts_with("AWS_") && !value.is_empty() {
                if let Ok(key) = key.to_ascii_lowercase().parse() {
                    builder = builder.with_config(key, value);
                }
            }
        }
    }
    builder
}

impl S3Client {
    pub fn new(cfg: S3Config) -> io::Result<Self> {
        let endpoint = Url::parse(&cfg.endpoint).map_err(io::Error::other)?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || !endpoint.has_host()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(invalid(
                "expected an HTTP or HTTPS S3 endpoint with host and optional port",
            ));
        }
        if cfg.bucket.is_empty()
            || matches!(cfg.bucket.as_str(), "." | "..")
            || !cfg
                .bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || cfg.region.is_empty()
            || !cfg
                .region
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(invalid("invalid S3 bucket or region"));
        }
        if cfg.access_key.is_empty() != cfg.secret_key.is_empty() {
            return Err(invalid(
                "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be supplied together",
            ));
        }
        let allow_http = endpoint.scheme() == "http";
        let options = ClientOptions::new()
            .with_allow_http(allow_http)
            .with_allow_http2()
            .with_timeout(Duration::from_secs(30))
            .with_connect_timeout(Duration::from_secs(10));
        let http = ReqwestConnector::default()
            .connect(&options)
            .map_err(io::Error::other)?;
        let mut builder = aws_builder()
            .with_bucket_name(&cfg.bucket)
            .with_disable_bulk_delete(true)
            .with_region(&cfg.region)
            .with_endpoint(endpoint.as_str().trim_end_matches('/'))
            .with_virtual_hosted_style_request(false)
            .with_client_options(options)
            .with_allow_http(allow_http)
            .with_retry(RetryConfig {
                max_retries: 5,
                retry_timeout: Duration::from_secs(30),
                ..Default::default()
            });
        if !cfg.access_key.is_empty() {
            if [&cfg.access_key]
                .into_iter()
                .chain(cfg.session_token.iter())
                .any(|v| v.bytes().any(|b| !b.is_ascii_graphic()))
            {
                return Err(invalid("invalid S3 credentials"));
            }
            builder = builder
                .with_access_key_id(cfg.access_key)
                .with_secret_access_key(cfg.secret_key);
            if let Some(token) = cfg.session_token {
                builder = builder.with_token(token);
            }
        }
        let store = builder.build().map_err(io::Error::other)?;
        Ok(Self {
            credentials: store.credentials().clone(),
            store: Arc::new(store),
            prefix: cfg.prefix.trim_matches('/').to_owned(),
            bucket_url: format!("{endpoint}{}", cfg.bucket),
            region: cfg.region,
            http,
        })
    }

    // CreateBucket is outside the ObjectStore API. Use the store's rotating
    // credentials and signer for this bucket-level request.
    pub async fn ensure_bucket(&self) -> io::Result<()> {
        let body = if self.region == "us-east-1" {
            HttpRequestBody::empty()
        } else {
            format!(r#"<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>{}</LocationConstraint></CreateBucketConfiguration>"#, self.region).into()
        };
        let mut request = http::Request::put(&self.bucket_url)
            .body(body)
            .map_err(io::Error::other)?;
        let credentials = self
            .credentials
            .get_credential()
            .await
            .map_err(io::Error::other)?;
        AwsAuthorizer::new(&credentials, "s3", &self.region)
            .try_authorize(&mut request, None)
            .map_err(io::Error::other)?;
        let response = self.http.execute(request).await.map_err(io::Error::other)?;
        let status = response.status();
        let bytes = response
            .into_body()
            .bytes()
            .await
            .map_err(io::Error::other)?;
        let body = String::from_utf8_lossy(&bytes);
        if matches!(status.as_u16(), 200 | 204)
            || (status == 409
                && (body.contains("<Code>BucketAlreadyOwnedByYou</Code>")
                    || body.contains("<Code>BucketAlreadyExists</Code>")))
        {
            return Ok(());
        }
        Err(io::Error::other(format!(
            "S3 CreateBucket failed ({status}): {body}"
        )))
    }

    fn path(&self, key: &str) -> io::Result<Path> {
        Path::parse(format!("{}/{key}", self.prefix)).map_err(io::Error::other)
    }

    pub async fn put_object(&self, key: &str, body: &[u8]) -> io::Result<()> {
        let path = self.path(key)?;
        if body.len() <= MULTIPART_THRESHOLD {
            self.store
                .put(&path, PutPayload::from(Bytes::copy_from_slice(body)))
                .await
                .map_err(io::Error::other)?;
            return Ok(());
        }
        let mut upload = self
            .store
            .put_multipart(&path)
            .await
            .map_err(io::Error::other)?;
        let result = async {
            for chunk in body.chunks(MULTIPART_THRESHOLD) {
                upload
                    .put_part(Bytes::copy_from_slice(chunk).into())
                    .await?;
            }
            upload.complete().await
        }
        .await;
        if let Err(err) = result {
            let _ = upload.abort().await;
            return Err(io::Error::other(err));
        }
        Ok(())
    }

    pub async fn delete_object(&self, key: &str) -> io::Result<()> {
        let path = self.path(key)?;
        match self.store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(err) => Err(io::Error::other(err)),
        }
    }

    #[allow(dead_code)]
    pub async fn get_object(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        match self.store.get(&self.path(key)?).await {
            Ok(result) => Ok(Some(
                result.bytes().await.map_err(io::Error::other)?.to_vec(),
            )),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(err) => Err(io::Error::other(err)),
        }
    }

    pub async fn get_range(&self, key: &str, offset: u64, len: u64) -> io::Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let end = offset
            .checked_add(len)
            .ok_or_else(|| invalid("S3 range overflow"))?;
        let bytes = self
            .store
            .get_range(&self.path(key)?, offset..end)
            .await
            .map_err(io::Error::other)?;
        if bytes.len() as u64 != len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "incorrect S3 range length",
            ));
        }
        Ok(bytes.to_vec())
    }
}

#[cfg(test)]
#[path = "../tests/support/s3.rs"]
pub(crate) mod mock_s3;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering::SeqCst;

    fn config(endpoint: String) -> S3Config {
        S3Config {
            endpoint,
            bucket: "bucket".into(),
            prefix: "/test prefix/".into(),
            region: "us-east-1".into(),
            access_key: "test".into(),
            secret_key: "secret".into(),
            session_token: Some("token".into()),
        }
    }

    #[test]
    fn configuration() {
        let mut cfg = config("https://s3.amazonaws.com".into());
        cfg.session_token = None;
        cfg.access_key.clear();
        assert!(S3Client::new(cfg.clone()).is_err());
        cfg.secret_key.clear();
        assert!(S3Client::new(cfg.clone()).is_ok());
        cfg.access_key = "test".into();
        assert!(S3Client::new(cfg.clone()).is_err());
        cfg.access_key.clear();
        cfg.bucket = "bad/bucket".into();
        assert!(S3Client::new(cfg).is_err());
        for endpoint in ["ftp://example.com", "http://", "http://example.com/path"] {
            assert!(S3Client::new(config(endpoint.into())).is_err());
        }
    }

    #[tokio::test]
    async fn bucket_and_objects() {
        let (endpoint, stats) = mock_s3::start().await;
        let client = S3Client::new(config(endpoint)).unwrap();
        client.ensure_bucket().await.unwrap();
        for code in ["BucketAlreadyOwnedByYou", "BucketAlreadyExists"] {
            *stats.bucket_conflict.lock().unwrap() = Some(code);
            client.ensure_bucket().await.unwrap();
        }
        *stats.bucket_conflict.lock().unwrap() = Some("Other");
        assert!(client.ensure_bucket().await.is_err());
        let key = "d/é+%";
        stats.slow_down.store(true, SeqCst);
        client.put_object(key, b"abcdef").await.unwrap();
        assert_eq!(client.get_object(key).await.unwrap().unwrap(), b"abcdef");
        assert_eq!(client.get_range(key, 1, 3).await.unwrap(), b"bcd");
        assert_eq!(client.get_object("missing").await.unwrap(), None);
        assert!(client.get_range(key, u64::MAX, 1).await.is_err());
        assert!(client.get_range(key, 2, 0).await.unwrap().is_empty());
        client.delete_object(key).await.unwrap();
        client.delete_object(key).await.unwrap();
        assert_eq!(client.get_object(key).await.unwrap(), None);
        assert!(!stats.slow_down.load(SeqCst));
        assert!(stats.connections.load(SeqCst) < 5);
    }

    #[tokio::test]
    async fn multipart_boundary_and_abort() {
        let (endpoint, stats) = mock_s3::start().await;
        let client = S3Client::new(config(endpoint)).unwrap();
        let mut body = vec![42; MULTIPART_THRESHOLD];
        client.put_object("large", &body).await.unwrap();
        assert_eq!(stats.parts.load(SeqCst), 0);
        body.push(99);
        client.put_object("large", &body).await.unwrap();
        assert_eq!(stats.parts.load(SeqCst), 2);
        assert_eq!(client.get_object("large").await.unwrap().unwrap(), body);
        stats.fail_part.store(true, SeqCst);
        assert!(client.put_object("failed", &body).await.is_err());
        assert_eq!(stats.aborts.load(SeqCst), 1);
    }
}
