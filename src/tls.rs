use rustls::{
    client::ResolvesClientCert,
    server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier},
    sign::CertifiedKey,
    ClientConfig, RootCertStore, ServerConfig, SignatureScheme,
};
use std::{
    fs::File,
    io::{self, BufReader},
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

#[derive(Debug)]
struct Pair {
    checked: Instant,
    modified: [SystemTime; 2],
    key: Arc<CertifiedKey>,
}

#[derive(Debug)]
struct Resolver {
    paths: [String; 2],
    pair: Mutex<Pair>,
}

fn modified([cert, key]: &[String; 2]) -> io::Result<[SystemTime; 2]> {
    Ok([
        std::fs::metadata(cert)?.modified()?,
        std::fs::metadata(key)?.modified()?,
    ])
}

fn load([cert, key]: &[String; 2]) -> io::Result<Arc<CertifiedKey>> {
    let chain =
        rustls_pemfile::certs(&mut BufReader::new(File::open(cert)?)).collect::<io::Result<_>>()?;
    let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(key)?))?
        .ok_or_else(|| io::Error::other("missing private key"))?;
    let pair = CertifiedKey::from_der(chain, key, &rustls::crypto::aws_lc_rs::default_provider())
        .map_err(io::Error::other)?;
    pair.keys_match().map_err(io::Error::other)?;
    Ok(Arc::new(pair))
}

impl Resolver {
    fn current(&self) -> Arc<CertifiedKey> {
        let mut pair = self.pair.lock().unwrap();
        if pair.checked.elapsed() >= Duration::from_secs(1) {
            pair.checked = Instant::now();
            if let Ok(times) = modified(&self.paths) {
                if times != pair.modified {
                    // Rotation can briefly expose a mismatched pair. Retry until both files agree.
                    if let Ok(key) = load(&self.paths) {
                        pair.modified = times;
                        pair.key = key;
                    }
                }
            }
        }
        pair.key.clone()
    }
}

impl ResolvesServerCert for Resolver {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current())
    }
}

impl ResolvesClientCert for Resolver {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        Some(self.current())
    }
    fn has_certs(&self) -> bool {
        true
    }
}

#[derive(Clone, Default)]
pub struct Tls {
    acceptor: Option<TlsAcceptor>,
    connector: Option<TlsConnector>,
}

impl Tls {
    pub fn new(prefix: &str, cert: String, key: String, ca: String) -> io::Result<Self> {
        if cert.is_empty() && key.is_empty() && ca.is_empty() {
            return Ok(Self::default());
        }
        let paths = [cert, key];
        let pair = Pair {
            checked: Instant::now(),
            modified: modified(&paths)?,
            key: load(&paths)?,
        };
        let resolver = Arc::new(Resolver {
            paths,
            pair: Mutex::new(pair),
        });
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
        // Resumed handshakes can bypass the resolver after a certificate rotation.
        server.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        server.send_tls13_tickets = 0;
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
        Ok(Self {
            acceptor: Some(TlsAcceptor::from(Arc::new(server))),
            connector,
        })
    }

    pub fn scheme(&self) -> &'static str {
        if self.acceptor.is_some() {
            "https"
        } else {
            "http"
        }
    }

    pub async fn accept(&self, s: TcpStream) -> io::Result<Socket> {
        s.set_nodelay(true)?;
        match &self.acceptor {
            Some(a) => Ok(Box::new(
                tokio::time::timeout(Duration::from_secs(5), a.accept(s)).await??,
            )),
            None => Ok(Box::new(s)),
        }
    }

    pub async fn connect(&self, addr: &str) -> io::Result<Socket> {
        let s = TcpStream::connect(addr).await?;
        s.set_nodelay(true)?;
        match &self.connector {
            Some(c) => {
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
