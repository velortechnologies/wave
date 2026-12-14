#![forbid(unsafe_code)]
//! Native PSRT client for Velor Wave. No MQTT, runtime or background thread required.
#[cfg(feature = "server")]
pub mod server;
#[cfg(feature = "tls")]
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, ServerName, pem::PemObject},
};
use std::{
    io::{Error, ErrorKind, Read, Result, Write},
    net::{TcpStream, ToSocketAddrs, UdpSocket},
    time::Duration,
};
#[cfg(feature = "tokio")]
pub mod async_client;

fn invalid(s: &str) -> Error {
    Error::new(ErrorKind::InvalidData, s.to_owned())
}
fn checked(s: &str) -> Result<&[u8]> {
    if s.contains('\0') {
        return Err(invalid("unexpected NUL"));
    }
    Ok(s.as_bytes())
}
fn topic(s: &str) -> Result<&[u8]> {
    if s.is_empty() {
        return Err(invalid("empty topic"));
    }
    checked(s)
}
#[derive(Clone)]
pub struct Config {
    addr: String,
    user: String,
    password: String,
    timeout: Duration,
    max_frame: usize,
    secure: Option<(String, Option<Vec<u8>>)>,
}
impl Config {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            user: String::new(),
            password: String::new(),
            timeout: Duration::from_secs(5),
            max_frame: 16 << 20,
            secure: None,
        }
    }
    pub fn auth(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        self.user = user.into();
        self.password = password.into();
        self
    }
    pub fn timeout(mut self, t: Duration) -> Self {
        self.timeout = t;
        self
    }
    pub fn max_frame(mut self, n: usize) -> Self {
        self.max_frame = n;
        self
    }
    #[cfg(feature = "tls")]
    pub fn tls(mut self, server_name: impl Into<String>, ca_pem: Option<Vec<u8>>) -> Self {
        self.secure = Some((server_name.into(), ca_pem));
        self
    }
    #[cfg(feature = "tls")]
    fn security(&self) -> Result<Option<(ServerName<'static>, std::sync::Arc<ClientConfig>)>> {
        let Some((name, cert)) = &self.secure else {
            return Ok(None);
        };
        let mut roots = RootCertStore::empty();
        if let Some(pem) = cert {
            for c in CertificateDer::pem_slice_iter(pem) {
                roots.add(c.map_err(Error::other)?).map_err(Error::other)?;
            }
            if roots.is_empty() {
                return Err(invalid("missing CA"));
            }
        } else {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        let cfg =
            ClientConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
                .with_safe_default_protocol_versions()
                .map_err(Error::other)?
                .with_root_certificates(roots)
                .with_no_client_auth();
        Ok(Some((
            ServerName::try_from(name.clone()).map_err(Error::other)?,
            cfg.into(),
        )))
    }
    fn hello(&self, k: u8) -> [u8; 3] {
        [238, k, u8::from(self.secure.is_some())]
    }
    fn login(&self) -> Result<Vec<u8>> {
        frame(&[], &[checked(&self.user)?, &[0], checked(&self.password)?])
    }
}
fn frame(head: &[u8], parts: &[&[u8]]) -> Result<Vec<u8>> {
    let n = parts.iter().map(|p| p.len()).sum::<usize>();
    let mut b = head.to_vec();
    b.extend(u32::try_from(n).map_err(Error::other)?.to_le_bytes());
    for p in parts {
        b.extend_from_slice(p);
    }
    Ok(b)
}
fn status(s: u8) -> Result<()> {
    match s {
        1 => Ok(()),
        254 => Err(Error::new(ErrorKind::PermissionDenied, "access denied")),
        _ => Err(invalid("PSRT operation failed")),
    }
}
#[derive(Debug, PartialEq, Eq)]
pub struct Message {
    pub topic: String,
    pub payload: Vec<u8>,
}
fn message(mut b: Vec<u8>) -> Result<Message> {
    let n = b
        .iter()
        .position(|&x| x == 0)
        .ok_or_else(|| invalid("missing topic"))?;
    let payload = b.split_off(n + 1);
    b.pop();
    Ok(Message {
        topic: String::from_utf8(b).map_err(Error::other)?,
        payload,
    })
}
fn msg_len(h: [u8; 5], max: usize) -> Result<usize> {
    let [priority, first, second, third, fourth] = h;
    let n = u32::from_le_bytes([first, second, third, fourth]) as usize;
    if priority != 127 || n > max || n == 0 {
        return Err(invalid("invalid PSRT frame"));
    }
    Ok(n)
}
trait Duplex: Read + Write + Send {}
impl<T: Read + Write + Send> Duplex for T {}
type Stream = Box<dyn Duplex>;
fn open(cfg: &Config, k: u8) -> Result<Stream> {
    let mut tcp = cfg
        .addr
        .to_socket_addrs()?
        .find_map(|a| TcpStream::connect_timeout(&a, cfg.timeout).ok())
        .ok_or_else(|| Error::new(ErrorKind::NotConnected, "connect failed"))?;
    tcp.set_nodelay(true)?;
    tcp.set_read_timeout(Some(cfg.timeout))?;
    tcp.set_write_timeout(Some(cfg.timeout))?;
    tcp.write_all(&cfg.hello(k))?;
    #[cfg(feature = "tls")]
    if let Some((name, c)) = cfg.security()? {
        return Ok(Box::new(rustls::StreamOwned::new(
            rustls::ClientConnection::new(c, name).map_err(Error::other)?,
            tcp,
        )));
    }
    Ok(Box::new(tcp))
}
fn read<const N: usize>(s: &mut Stream) -> Result<[u8; N]> {
    let mut b = [0; N];
    s.read_exact(&mut b)?;
    Ok(b)
}
fn start(cfg: &Config, k: u8) -> Result<Stream> {
    let mut s = open(cfg, k)?;
    if read::<4>(&mut s)? != [238, k, 1, 0] {
        return Err(invalid("PSRT greeting"));
    }
    Ok(s)
}
pub struct Client {
    ctl: Stream,
    data: Stream,
    max: usize,
}
impl Client {
    pub fn connect(cfg: &Config) -> Result<Self> {
        let mut ctl = start(cfg, 170)?;
        ctl.write_all(&cfg.login()?)?;
        ctl.flush()?;
        let token = read::<32>(&mut ctl)?;
        let mut data = start(cfg, 171)?;
        data.write_all(&token)?;
        data.write_all(&[2])?;
        data.flush()?;
        status(read::<1>(&mut data)?[0])?;
        Ok(Self {
            ctl,
            data,
            max: cfg.max_frame,
        })
    }
    fn command(&mut self, b: &[u8]) -> Result<()> {
        self.ctl.write_all(b)?;
        self.ctl.flush()?;
        status(read::<1>(&mut self.ctl)?[0])
    }
    pub fn ping(&mut self) -> Result<()> {
        self.command(&[0])
    }
    pub fn bye(mut self) -> Result<()> {
        self.command(&[255])
    }
    pub fn subscribe(&mut self, t: &str) -> Result<()> {
        self.command(&frame(&[2], &[topic(t)?])?)
    }
    /// Send all filters as one PSRT subscription request.
    pub fn subscribe_bulk(&mut self, filters: &[&str]) -> Result<()> {
        if filters.is_empty() {
            return Err(invalid("empty subscription"));
        }
        for filter in filters {
            topic(filter)?;
        }
        self.command(&frame(&[2], &[filters.join("\0").as_bytes()])?)
    }
    pub fn unsubscribe(&mut self, t: &str) -> Result<()> {
        self.command(&frame(&[3], &[topic(t)?])?)
    }
    pub fn publish(&mut self, t: &str, p: &[u8]) -> Result<()> {
        self.command(&frame(&[1, 127], &[topic(t)?, &[0], p])?)
    }
    pub fn recv(&mut self) -> Result<Message> {
        self.receive(None)
    }
    /// Stop waiting through idle keepalives. Individual socket reads use Config::timeout.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Message> {
        self.receive(Some(timeout))
    }
    fn receive(&mut self, timeout: Option<Duration>) -> Result<Message> {
        let start = std::time::Instant::now();
        loop {
            if timeout.is_some_and(|t| start.elapsed() >= t) {
                return Err(Error::new(ErrorKind::TimedOut, "message timeout"));
            }

            match read::<1>(&mut self.data)?[0] {
                0 => self.ping()?,
                1 => {
                    let mut b = vec![0; msg_len(read(&mut self.data)?, self.max)?];
                    self.data.read_exact(&mut b)?;
                    return message(b);
                }
                _ => return Err(invalid("PSRT event")),
            }
        }
    }
}
pub struct UdpClient {
    socket: UdpSocket,
    config: Config,
    key: Option<Vec<u8>>,
}
impl UdpClient {
    pub fn connect(cfg: &Config) -> Result<Self> {
        if cfg.hello(170)[2] != 0 {
            return Err(invalid("UDP uses an AES key, not TLS"));
        }
        let addr = cfg
            .addr
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| invalid("address"))?;
        let socket = UdpSocket::bind(if addr.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        })?;
        socket.connect(addr)?;
        socket.set_read_timeout(Some(cfg.timeout))?;
        Ok(Self {
            socket,
            config: cfg.clone(),
            key: None,
        })
    }
    #[cfg(feature = "crypto")]
    pub fn encrypted(mut self, key: &[u8]) -> Result<Self> {
        if !matches!(key.len(), 16 | 32) {
            return Err(invalid("AES key length"));
        }
        self.key = Some(key.to_vec());
        Ok(self)
    }
    pub fn publish(&mut self, t: &str, payload: &[u8], confirmed: bool) -> Result<()> {
        let b = datagram(&self.config, self.key.as_deref(), t, payload, confirmed)?;
        self.socket.send(&b)?;
        if confirmed {
            let mut ack = [0; 6];
            let n = self.socket.recv(&mut ack)?;
            check_ack(&ack[..n])?;
        }
        Ok(())
    }
}
fn check_ack(ack: &[u8]) -> Result<()> {
    if ack != [238, 170, 1, 0, 1] {
        return Err(invalid("UDP ACK"));
    }
    Ok(())
}
fn datagram(
    cfg: &Config,
    key: Option<&[u8]>,
    name: &str,
    data: &[u8],
    confirmed: bool,
) -> Result<Vec<u8>> {
    let mut b = vec![238, 170, 1, 0, 0];
    b.extend(checked(&cfg.user)?);
    b.push(0);
    let mut body = vec![if confirmed { 1 } else { 33 }, 127];
    body.extend(topic(name)?);
    body.push(0);
    body.extend(data);
    if key.is_none() {
        b.extend(checked(&cfg.password)?);
        b.push(0);
    }
    if let Some(secret) = key {
        #[cfg(feature = "crypto")]
        {
            use ring::{
                aead::{AES_128_GCM, AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
                rand::{SecureRandom, SystemRandom},
            };
            let alg = if secret.len() == 16 {
                b[4] = 2;
                &AES_128_GCM
            } else {
                b[4] = 3;
                &AES_256_GCM
            };
            let cipher =
                LessSafeKey::new(UnboundKey::new(alg, secret).map_err(|_| invalid("key"))?);
            let mut nonce = [0; 12];
            SystemRandom::new()
                .fill(&mut nonce)
                .map_err(|_| invalid("rng"))?;
            b.extend(nonce);
            cipher
                .seal_in_place_append_tag(
                    Nonce::assume_unique_for_key(nonce),
                    Aad::empty(),
                    &mut body,
                )
                .map_err(|_| invalid("encrypt"))?;
        }
        #[cfg(not(feature = "crypto"))]
        {
            let _ = secret;
            return Err(invalid("enable crypto"));
        }
    }
    b.extend(body);
    Ok(b)
}
