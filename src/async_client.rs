//! Tokio transport; reconnect after cancellation or an I/O error.
use super::{Config, Message, frame, invalid, message, msg_len, status, topic};
use std::{io::Result, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Duplex for T {}
type Stream = Box<dyn Duplex>;
async fn open(cfg: &Config, k: u8) -> Result<Stream> {
    let mut tcp = TcpStream::connect(&cfg.addr).await?;
    tcp.set_nodelay(true)?;
    tcp.write_all(&cfg.hello(k)).await?;
    #[cfg(feature = "tls")]
    if let Some((name, c)) = cfg.security()? {
        return Ok(Box::new(
            tokio_rustls::TlsConnector::from(c)
                .connect(name, tcp)
                .await?,
        ));
    }
    Ok(Box::new(tcp))
}
async fn start(cfg: &Config, k: u8) -> Result<Stream> {
    let mut s = open(cfg, k).await?;
    let mut hello = [0; 4];
    s.read_exact(&mut hello).await?;
    if hello != [238, k, 1, 0] {
        return Err(invalid("PSRT greeting"));
    }
    Ok(s)
}
pub struct Client {
    ctl: Stream,
    data: Stream,
    max: usize,
    limit: Duration,
}
impl Client {
    pub async fn connect(cfg: &Config) -> Result<Self> {
        timeout(cfg.timeout, async {
            let mut ctl = start(cfg, 170).await?;
            ctl.write_all(&cfg.login()?).await?;
            ctl.flush().await?;
            let mut token = [0; 33];
            ctl.read_exact(&mut token[..32]).await?;
            token[32] = 2;
            let mut data = start(cfg, 171).await?;
            data.write_all(&token).await?;
            data.flush().await?;
            status(data.read_u8().await?)?;
            Ok(Self {
                ctl,
                data,
                max: cfg.max_frame,
                limit: cfg.timeout,
            })
        })
        .await?
    }
    async fn command(&mut self, b: &[u8]) -> Result<()> {
        timeout(self.limit, async {
            self.ctl.write_all(b).await?;
            self.ctl.flush().await?;
            status(self.ctl.read_u8().await?)
        })
        .await?
    }
    pub async fn ping(&mut self) -> Result<()> {
        self.command(&[0]).await
    }
    pub async fn bye(mut self) -> Result<()> {
        self.command(&[255]).await
    }
    pub async fn subscribe(&mut self, t: &str) -> Result<()> {
        self.command(&frame(&[2], &[topic(t)?])?).await
    }
    pub async fn unsubscribe(&mut self, t: &str) -> Result<()> {
        self.command(&frame(&[3], &[topic(t)?])?).await
    }
    pub async fn publish(&mut self, t: &str, p: &[u8]) -> Result<()> {
        self.command(&frame(&[1, 127], &[topic(t)?, &[0], p])?)
            .await
    }
    pub async fn recv(&mut self) -> Result<Message> {
        loop {
            match timeout(self.limit, self.data.read_u8()).await?? {
                0 => self.ping().await?,
                1 => {
                    return timeout(self.limit, async {
                        let mut header = [0; 5];
                        self.data.read_exact(&mut header).await?;
                        let mut b = vec![0; msg_len(header, self.max)?];
                        self.data.read_exact(&mut b).await?;
                        message(b)
                    })
                    .await?;
                }
                _ => return Err(invalid("PSRT event")),
            }
        }
    }
}
pub struct UdpClient {
    socket: tokio::net::UdpSocket,
    config: Config,
    key: Option<Vec<u8>>,
}
impl UdpClient {
    pub async fn connect(cfg: &Config) -> Result<Self> {
        if cfg.hello(170)[2] != 0 {
            return Err(invalid("UDP uses an AES key, not TLS"));
        }
        let addr = tokio::net::lookup_host(&cfg.addr)
            .await?
            .next()
            .ok_or_else(|| invalid("address"))?;
        let socket = tokio::net::UdpSocket::bind(if addr.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        })
        .await?;
        socket.connect(addr).await?;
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
    pub async fn publish(&mut self, t: &str, payload: &[u8], confirmed: bool) -> Result<()> {
        let b = super::datagram(&self.config, self.key.as_deref(), t, payload, confirmed)?;
        self.socket.send(&b).await?;
        if confirmed {
            let mut ack = [0; 6];
            let n = timeout(self.config.timeout, self.socket.recv(&mut ack)).await??;
            super::check_ack(&ack[..n])?;
        }
        Ok(())
    }
}
