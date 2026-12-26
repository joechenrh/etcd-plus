use rustls::{
    server::WebPkiClientVerifier,
    sign::{CertifiedKey, SingleCertAndKey},
    ClientConfig, RootCertStore, ServerConfig,
};
use std::{
    fs::File,
    io::{self, BufReader},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
pub type Socket = Box<dyn Stream>;

struct Credentials {
    prefix: String,
    cert: String,
    key: String,
    ca: String,
}

#[derive(Clone)]
struct Epoch {
    modified: [Option<SystemTime>; 3],
    server: Arc<ServerConfig>,
    connector: Option<TlsConnector>,
}

impl Credentials {
    fn modified(&self) -> io::Result<[Option<SystemTime>; 3]> {
        Ok([
            Some(std::fs::metadata(&self.cert)?.modified()?),
            Some(std::fs::metadata(&self.key)?.modified()?),
            if self.ca.is_empty() {
                None
            } else {
                Some(std::fs::metadata(&self.ca)?.modified()?)
            },
        ])
    }

    fn build(&self, modified: [Option<SystemTime>; 3]) -> io::Result<Epoch> {
        let Self {
            prefix,
            cert,
            key,
            ca,
        } = self;
        let chain = rustls_pemfile::certs(&mut BufReader::new(File::open(cert)?))
            .collect::<io::Result<_>>()?;
        let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(key)?))?
            .ok_or_else(|| io::Error::other("missing private key"))?;
        let pair =
            CertifiedKey::from_der(chain, key, &rustls::crypto::aws_lc_rs::default_provider())
                .map_err(io::Error::other)?;
        pair.keys_match().map_err(io::Error::other)?;
        let resolver = Arc::new(SingleCertAndKey::from(pair));
        let mut roots = RootCertStore::empty();
        let builder = ServerConfig::builder();
        let server = if ca.is_empty() {
            builder.with_no_client_auth()
        } else {
            for cert in rustls_pemfile::certs(&mut BufReader::new(File::open(ca)?)) {
                roots.add(cert?).map_err(io::Error::other)?;
            }
            builder.with_client_cert_verifier(
                WebPkiClientVerifier::builder(Arc::new(roots.clone()))
                    .build()
                    .map_err(io::Error::other)?,
            )
        };
        let mut server = server.with_cert_resolver(resolver.clone());
        if prefix == "client" {
            server.alpn_protocols.push(b"h2".to_vec());
        }
        let connector = if prefix == "peer" {
            if roots.is_empty() {
                roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
                if roots.is_empty() {
                    return Err(io::Error::other("no peer trust roots"));
                }
            }
            let client = ClientConfig::builder()
                .with_root_certificates(roots)
                .with_client_cert_resolver(resolver);
            Some(TlsConnector::from(Arc::new(client)))
        } else {
            None
        };
        Ok(Epoch {
            modified,
            server: Arc::new(server),
            connector,
        })
    }
}

struct Reloadable {
    files: Credentials,
    epoch: Mutex<Epoch>,
}

impl Reloadable {
    fn current(&self) -> io::Result<Epoch> {
        let mut epoch = self.epoch.lock().unwrap();
        let modified = self.files.modified()?;
        if modified != epoch.modified {
            // Each valid rotation replaces both session caches. A partial key pair
            // can keep serving the previous epoch only while trust roots are unchanged.
            match self.files.build(modified) {
                Ok(next) => *epoch = next,
                Err(e) if modified[2] != epoch.modified[2] => return Err(e),
                Err(_) => {}
            }
        }
        Ok(epoch.clone())
    }
}

#[derive(Clone, Default)]
pub struct Tls {
    reload: Option<Arc<Reloadable>>,
}

impl Tls {
    pub fn new(prefix: &str, cert: String, key: String, ca: String) -> io::Result<Self> {
        if cert.is_empty() && key.is_empty() && ca.is_empty() {
            return Ok(Self::default());
        }
        let files = Credentials {
            prefix: prefix.into(),
            cert,
            key,
            ca,
        };
        let epoch = Mutex::new(files.build(files.modified()?)?);
        Ok(Self {
            reload: Some(Arc::new(Reloadable { files, epoch })),
        })
    }

    pub fn scheme(&self) -> &'static str {
        if self.reload.is_some() {
            "https"
        } else {
            "http"
        }
    }

    pub async fn accept(&self, s: TcpStream) -> io::Result<Socket> {
        s.set_nodelay(true)?;
        match &self.reload {
            Some(a) => Ok(Box::new(
                tokio::time::timeout(
                    Duration::from_secs(5),
                    TlsAcceptor::from(a.current()?.server).accept(s),
                )
                .await??,
            )),
            None => Ok(Box::new(s)),
        }
    }

    pub async fn connect(&self, addr: &str) -> io::Result<Socket> {
        let s = TcpStream::connect(addr).await?;
        s.set_nodelay(true)?;
        match &self.reload {
            Some(reload) => {
                let Some(c) = reload.current()?.connector else {
                    return Ok(Box::new(s));
                };
                let host = addr
                    .rsplit_once(':')
                    .ok_or(io::ErrorKind::InvalidInput)?
                    .0
                    .trim_matches(['[', ']']);
                let name = host.to_owned().try_into().map_err(io::Error::other)?;
                Ok(Box::new(c.connect(name, s).await?))
            }
            None => Ok(Box::new(s)),
        }
    }
}

#[test]
fn reject_invalid_initial_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("cert.pem").to_str().unwrap().to_owned();
    let key = dir.path().join("key.pem").to_str().unwrap().to_owned();
    let ca = dir.path().join("ca.pem").to_str().unwrap().to_owned();
    let leaf = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(&cert, leaf.cert.pem()).unwrap();
    assert!(Tls::new("client", cert.clone(), key.clone(), String::new()).is_err());
    std::fs::write(&key, rcgen::KeyPair::generate().unwrap().serialize_pem()).unwrap();
    assert!(Tls::new("stats", cert.clone(), key.clone(), String::new()).is_err());
    std::fs::write(&key, leaf.key_pair.serialize_pem()).unwrap();
    std::fs::write(&ca, "invalid").unwrap();
    assert!(Tls::new("peer", cert, key, ca).is_err());
}

#[tokio::test]
async fn sessions_resume_only_within_a_certificate_epoch() {
    use rustls::HandshakeKind;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn handshake(server: Arc<ServerConfig>, client: &TlsConnector) -> HandshakeKind {
        let (a, b) = tokio::io::duplex(16384);
        let acceptor = TlsAcceptor::from(server);
        let (server, client) = tokio::join!(
            acceptor.accept(a),
            client.connect("localhost".try_into().unwrap(), b)
        );
        // Read through the post-handshake TLS 1.3 tickets.
        let mut client = client.unwrap();
        server.unwrap().write_u8(1).await.unwrap();
        assert_eq!(client.read_u8().await.unwrap(), 1);
        client.get_ref().1.handshake_kind().unwrap()
    }

    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("cert.pem");
    let key = dir.path().join("key.pem");
    let leaf = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let next = rcgen::CertificateParams::new(vec!["localhost".into()])
        .unwrap()
        .self_signed(&leaf.key_pair)
        .unwrap();
    std::fs::write(&cert, leaf.cert.pem()).unwrap();
    std::fs::write(&key, leaf.key_pair.serialize_pem()).unwrap();
    File::open(&cert)
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH)
        .unwrap();
    let tls = Tls::new(
        "client",
        cert.to_str().unwrap().into(),
        key.to_str().unwrap().into(),
        String::new(),
    )
    .unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(leaf.cert.der().clone()).unwrap();
    roots.add(next.der().clone()).unwrap();
    let client = TlsConnector::from(Arc::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ));
    let config = || tls.reload.as_ref().unwrap().current().unwrap().server;
    let first = config();
    assert_eq!(handshake(first.clone(), &client).await, HandshakeKind::Full);
    assert_eq!(handshake(config(), &client).await, HandshakeKind::Resumed);
    std::fs::write(cert, next.pem()).unwrap();
    let rotated = config();
    assert!(!Arc::ptr_eq(&first, &rotated));
    assert_eq!(handshake(rotated, &client).await, HandshakeKind::Full);
}
