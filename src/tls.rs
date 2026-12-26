use rustls::{
    server::WebPkiClientVerifier,
    sign::{CertifiedKey, SingleCertAndKey},
    ClientConfig, RootCertStore, ServerConfig,
};
use std::{
    fs::File,
    io::{self, BufReader},
    os::unix::fs::MetadataExt,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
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

type Stamp = (SystemTime, u64, u64);

fn stamp(path: &str) -> io::Result<Stamp> {
    let meta = std::fs::metadata(path)?;
    Ok((meta.modified()?, meta.len(), meta.ino()))
}

#[derive(Clone)]
struct Epoch {
    pair: [Stamp; 2],
    ca_stamp: Option<Stamp>,
    server: Arc<ServerConfig>,
    connector: Option<TlsConnector>,
}

impl Credentials {
    fn ca_stamp(&self) -> io::Result<Option<Stamp>> {
        (!self.ca.is_empty()).then(|| stamp(&self.ca)).transpose()
    }

    fn pair(&self) -> io::Result<[Stamp; 2]> {
        Ok([stamp(&self.cert)?, stamp(&self.key)?])
    }

    fn refresh(&self, epoch: &mut Epoch) -> io::Result<()> {
        let ca = self.ca_stamp()?;
        let pair = match self.pair() {
            Err(e) if ca == epoch.ca_stamp && e.kind() == io::ErrorKind::NotFound => return Ok(()),
            result => result?,
        };
        if ca != epoch.ca_stamp {
            *epoch = self.build(pair, ca)?;
        } else if pair != epoch.pair {
            // Keep serving the last matching pair during a partial rotation.
            if let Ok(next) = self.build(pair, ca) {
                *epoch = next;
            }
        }
        Ok(())
    }

    fn build(&self, pair_stamp: [Stamp; 2], ca_stamp: Option<Stamp>) -> io::Result<Epoch> {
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
            pair: pair_stamp,
            ca_stamp,
            server: Arc::new(server),
            connector,
        })
    }
}

struct ReloadState {
    epoch: Epoch,
    checked: Instant,
    error: Option<Arc<io::Error>>,
}

struct Reloadable {
    files: Credentials,
    state: Mutex<ReloadState>,
}

impl Reloadable {
    const INTERVAL: Duration = Duration::from_secs(1);

    fn current(&self) -> io::Result<Epoch> {
        let mut state = self.state.lock().unwrap();
        if state.checked.elapsed() >= Self::INTERVAL {
            state.checked = Instant::now();
            // Cache failures too so throttling never bypasses a failed CA check.
            state.error = self.files.refresh(&mut state.epoch).err().map(Arc::new);
        }
        if let Some(e) = &state.error {
            return Err(io::Error::new(e.kind(), e.clone()));
        }
        Ok(state.epoch.clone())
    }

    #[cfg(test)]
    fn force_recheck(&self) {
        self.state.lock().unwrap().checked -= Self::INTERVAL;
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
        let state = Mutex::new(ReloadState {
            epoch: files.build(files.pair()?, files.ca_stamp()?)?,
            checked: Instant::now(),
            error: None,
        });
        Ok(Self {
            reload: Some(Arc::new(Reloadable { files, state })),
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
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "TLS client connector not configured",
                    ));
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
    let replacement = dir.path().join("replacement.pem");
    std::fs::write(&replacement, next.pem()).unwrap();
    File::open(&replacement)
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH)
        .unwrap();
    std::fs::rename(replacement, cert).unwrap();
    tls.reload.as_ref().unwrap().force_recheck();
    let rotated = config();
    assert!(!Arc::ptr_eq(&first, &rotated));
    assert_eq!(handshake(rotated, &client).await, HandshakeKind::Full);
}

#[test]
fn partial_rotation_keeps_the_epoch_only_with_unchanged_trust_roots() {
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("cert.pem");
    let key = dir.path().join("key.pem");
    let ca = dir.path().join("ca.pem");
    let leaf = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    fs::write(&cert, leaf.cert.pem()).unwrap();
    fs::write(&key, leaf.key_pair.serialize_pem()).unwrap();
    fs::write(&ca, leaf.cert.pem()).unwrap();
    let tls = Tls::new(
        "peer",
        cert.to_str().unwrap().into(),
        key.to_str().unwrap().into(),
        ca.to_str().unwrap().into(),
    )
    .unwrap();
    let reload = tls.reload.unwrap();
    let first = reload.current().unwrap().server;
    let recheck = || {
        reload.force_recheck();
        reload.current()
    };

    let missing = dir.path().join("missing");
    for path in [&cert, &key] {
        fs::rename(path, &missing).unwrap();
        assert!(Arc::ptr_eq(&first, &recheck().unwrap().server));
        fs::rename(&missing, path).unwrap();
    }
    fs::write(&key, rcgen::KeyPair::generate().unwrap().serialize_pem()).unwrap();
    File::open(&key)
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH)
        .unwrap();
    assert!(Arc::ptr_eq(&first, &recheck().unwrap().server));
    let checked = reload.state.lock().unwrap().checked;
    assert!(Arc::ptr_eq(&first, &reload.current().unwrap().server));
    assert_eq!(reload.state.lock().unwrap().checked, checked);

    fs::remove_file(&ca).unwrap();
    assert!(recheck().is_err());
    fs::write(&ca, "invalid").unwrap();
    assert!(recheck().is_err());
    assert!(reload.current().is_err());
    fs::write(&ca, leaf.cert.pem()).unwrap();
    fs::write(&key, leaf.key_pair.serialize_pem()).unwrap();
    assert!(!Arc::ptr_eq(&first, &recheck().unwrap().server));
}

#[tokio::test]
async fn stats_ca_requires_a_client_certificate() {
    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("cert.pem").to_str().unwrap().to_owned();
    let key = dir.path().join("key.pem").to_str().unwrap().to_owned();
    let leaf = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(&cert, leaf.cert.pem()).unwrap();
    std::fs::write(&key, leaf.key_pair.serialize_pem()).unwrap();
    let tls = Tls::new("stats", cert.clone(), key, cert).unwrap();
    let server = TlsAcceptor::from(tls.reload.unwrap().current().unwrap().server);
    let mut roots = RootCertStore::empty();
    roots.add(leaf.cert.der().clone()).unwrap();
    let client = TlsConnector::from(Arc::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ));
    let (a, b) = tokio::io::duplex(16384);
    let (accepted, _) = tokio::join!(
        server.accept(a),
        client.connect("localhost".try_into().unwrap(), b)
    );
    let err = accepted.unwrap_err();
    assert_eq!(
        err.get_ref().unwrap().downcast_ref::<rustls::Error>(),
        Some(&rustls::Error::NoCertificatesPresented)
    );
}
