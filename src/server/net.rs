use super::{
    Access, Arc, Config, Context, Duration, HashMap, Hub, Id, Instant, Login, Msg, Replica, Result,
    Session, SocketAddr, Stats, Tree, VecDeque, bail, connect, ensure, ps_len, split, udp, var,
};
use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use mio::{
    Events, Interest, Poll, Token, Waker,
    net::{TcpListener, TcpStream, UdpSocket, UnixListener, UnixStream},
};
use rtsc::channel::{DefaultReceiver, DefaultSender};
use rustls::ServerConnection;
use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
use std::{
    io::{self, ErrorKind, Read as IoRead, Write},
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
};
#[derive(Clone, Copy, PartialEq)]
pub(super) enum State {
    Hello,
    Login,
    Data,
    Ps,
    Push,
    Connect,
    Mqtt,
    Web,
}
enum Socket {
    Tcp(TcpStream),
    Unix(UnixStream),
}
impl IoRead for Socket {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.read(b),
            Self::Unix(s) => s.read(b),
        }
    }
}
impl Write for Socket {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.write(b),
            Self::Unix(s) => s.write(b),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
enum Listener {
    Tcp(TcpListener, State, bool),
    Unix(UnixListener),
}
impl Listener {
    fn accept(&self) -> io::Result<(Socket, State, bool)> {
        match self {
            Self::Tcp(l, m, t) => {
                let x = l.accept()?.0;
                x.set_nodelay(true)?;
                Ok((Socket::Tcp(x), *m, *t))
            }
            Self::Unix(l) => Ok((Socket::Unix(l.accept()?.0), State::Hello, false)),
        }
    }
}
pub(super) struct Conn {
    socket: Socket,
    pub(super) tls: Option<Box<ServerConnection>>,
    pub state: State,
    pub sid: Option<Id>,
    input: Vec<u8>,
    pub out: VecDeque<Vec<u8>>,
    pos: usize,
    pub bytes: usize,
    pub write: Instant,
    last: Instant,
    pub keep: Option<Duration>,
    pub max: usize,
    pub window: usize,
    pub aliases: HashMap<u16, String>,
    pub closing: bool,
    pub dead: bool,
    busy: bool,
    pub repl: Option<String>,
}
fn would(e: &io::Error) -> bool {
    e.kind() == ErrorKind::WouldBlock
}
impl Conn {
    fn tls(&mut self, t: Option<&Arc<rustls::ServerConfig>>) -> Result<()> {
        self.tls = Some(Box::new(ServerConnection::new(
            t.cloned().context("TLS unavailable")?,
        )?));
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        loop {
            if let Some(s) = self.tls.as_mut() {
                while s.wants_write() {
                    match s.write_tls(&mut self.socket) {
                        Ok(0) => bail!("EOF"),
                        Ok(_) => (),
                        Err(e) if would(&e) => return Ok(()),
                        Err(e) => return Err(e.into()),
                    }
                }
                if s.is_handshaking() {
                    return Ok(());
                }
            }
            let Some(front) = self.out.front() else { break };
            let part = &front[self.pos..];
            let r = if let Some(s) = self.tls.as_mut() {
                s.writer().write(part)
            } else {
                self.socket.write(part)
            };
            match r {
                Ok(0) => bail!("EOF"),
                Ok(n) => {
                    self.pos += n;
                    if self.pos == front.len() {
                        self.bytes -= self.pos;
                        self.pos = 0;
                        self.out.pop_front();
                        self.write = Instant::now();
                    }
                }
                Err(e) if would(&e) => break,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
    fn read(&mut self) -> Result<bool> {
        let mut b = [0u8; 16384];
        let limit = if self.state == State::Hello {
            3 - self.input.len()
        } else {
            b.len()
        };
        let r = if let Some(s) = self.tls.as_mut() {
            match s.reader().read(&mut b) {
                Err(e) if would(&e) => match s.read_tls(&mut self.socket) {
                    Ok(0) => bail!("TLS EOF"),
                    Ok(_) => {
                        s.process_new_packets()?;
                        return Ok(true);
                    }
                    Err(e) if would(&e) => return Ok(false),
                    Err(e) => return Err(e.into()),
                },
                x => x,
            }
        } else {
            self.socket.read(&mut b[..limit])
        };
        match r {
            Ok(0) => bail!("closed"),
            Ok(n) => {
                self.input.extend(&b[..n]);
                Ok(true)
            }
            Err(e) if would(&e) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
}
enum Work {
    Mqtt(Id, Vec<u8>),
    Ps(Id, Vec<u8>),
    Udp(Id, SocketAddr, Vec<u8>, bool),
}
pub(super) struct Task(Arc<Access>, u64, Work);
enum Done {
    Mqtt(Id, Result<Login>),
    Ps(Id, Result<String>),
    Udp(Id, SocketAddr, Result<(Msg, bool)>),
}
fn pool(n: usize, w: Waker) -> (DefaultSender<Task>, DefaultReceiver<(u64, Done)>) {
    let (tx, rx) = rtsc::channel_bounded!(n * 64);
    let (ret, done) = rtsc::channel_bounded!(n * 64);
    let w = Arc::new(w);
    for i in 0..n {
        let rx = rx.clone();
        let ret = ret.clone();
        let w = w.clone();
        std::thread::Builder::new()
            .name(format!("wave-{i}"))
            .spawn(move || {
                while let Ok(Task(a, g, op)) = rx.recv() {
                    let r = match op {
                        Work::Mqtt(id, b) => Done::Mqtt(id, connect(&b, &a, id)),
                        Work::Ps(id, b) => Done::Ps(id, split(&b).and_then(|(u, p)| a.login(u, p))),
                        Work::Udp(fd, addr, b, on) => Done::Udp(fd, addr, udp(&b, &a, on)),
                    };
                    if ret.send((g, r)).is_err() {
                        break;
                    }
                    let _ = w.wake();
                }
            })
            .unwrap();
    }
    (tx, done)
}
impl Hub {
    fn job(&mut self, id: Id, work: Work) -> Result<()> {
        self.todo
            .try_send(Task(self.acl.clone(), self.generation, work))
            .map_err(|_| anyhow::anyhow!("saturated"))?;
        self.net.get_mut(&id).unwrap().busy = true;
        Ok(())
    }
    fn login(&mut self, id: Id, user: String) -> Result<()> {
        ensure!(
            self.sessions.len() < self.cfg.server.max_sessions.unwrap_or(65536),
            "session limit"
        );
        let mut tok = [0; 32];
        SystemRandom::new()
            .fill(&mut tok)
            .map_err(|_| anyhow::anyhow!("random"))?;
        self.sessions.insert(
            id,
            Session {
                user,
                token: Some(tok),
                link: Some(id),
                ..Default::default()
            },
        );
        self.tokens.insert(tok, id);
        let c = self.net.get_mut(&id).unwrap();
        c.state = State::Ps;
        c.sid = Some(id);
        self.queue(id, tok.to_vec());
        Ok(())
    }
    fn step(&mut self, id: Id) -> Result<bool> {
        let conn = self.net.get_mut(&id).unwrap();
        let input = &conn.input;
        let server = &self.cfg.server;
        let length = match conn.state {
            State::Hello => 3,
            State::Data => 33,
            State::Login | State::Ps => match ps_len(
                input,
                conn.state == State::Login,
                conn.repl.is_some(),
                server.max_pub_size,
                server.max_topic_length,
            )? {
                Some(length) => length,
                None => return Ok(false),
            },
            State::Connect | State::Mqtt => {
                if input.len() < 2 {
                    return Ok(false);
                }
                let Some((size, k)) = var(&input[1..])? else {
                    return Ok(false);
                };
                ensure!(size <= server.max_pub_size, "too large");
                size + k + 1
            }
            State::Push => {
                ensure!(input.is_empty(), "unexpected data");
                return Ok(false);
            }
            State::Web => {
                ensure!(input.len() <= 8192, "header");
                if !input.windows(4).any(|server| server == b"\r\n\r\n") {
                    return Ok(false);
                }
                input.len()
            }
        };
        if input.len() < length {
            return Ok(false);
        }
        let mut input = std::mem::take(&mut conn.input);
        if input.len() > length {
            conn.input = input.split_off(length);
        }
        conn.last = Instant::now();
        match conn.state {
            State::Hello => {
                ensure!(input[0] == 238 && matches!(input[1], 170 | 171), "header");
                match input[2] {
                    0 if self.cfg.proto.allow_no_tls => (),
                    1 => conn.tls(self.tls.as_ref())?,
                    _ => bail!("mode"),
                }
                conn.state = if input[1] == 170 {
                    State::Login
                } else {
                    State::Data
                };
                self.queue(id, vec![238, input[1], 1, 0]);
            }
            State::Data => {
                let tok: [u8; 32] = input[..32].try_into()?;
                let sid = *self.tokens.get(&tok).context("token")?;
                let server = self.sessions.get_mut(&sid).unwrap();
                ensure!(server.data.is_none() && input[32] != 0, "duplicate or zero");
                let secure = conn.tls.is_some();
                ensure!(self.net[&sid].tls.is_some() == secure, "mode mismatch");
                let conn = self.net.get_mut(&id).unwrap();
                conn.state = State::Push;
                conn.sid = Some(sid);
                conn.keep = Some(Duration::from_millis(u64::from(input[32]) * 500));
                server.data = Some(id);
                self.status(id, 1);
            }
            State::Login => self.job(id, Work::Ps(id, input.split_off(4)))?,
            State::Ps => self.ps(id, &input)?,
            State::Mqtt | State::Connect => {
                let k = 1 + var(&input[1..])?.unwrap().1;
                if conn.state == State::Connect {
                    ensure!(input[0] == 16, "expected connect");
                    self.job(id, Work::Mqtt(id, input.split_off(k)))?;
                } else {
                    self.mqtt(id, input[0], &input[k..])?;
                }
            }
            State::Web => {
                conn.closing = true;
                let bytes = self.page(&input);
                self.queue(id, bytes);
            }
            State::Push => unreachable!(),
        }
        Ok(true)
    }
    fn drive(&mut self, id: Id) -> Result<()> {
        for _ in 0..64 {
            let c = self.net.get_mut(&id).context("closed")?;
            ensure!(!c.dead, "overflow");
            c.flush()?;
            if c.closing {
                ensure!(
                    !c.out.is_empty() || c.tls.as_ref().is_some_and(|s| s.wants_write()),
                    "done"
                );
                return Ok(());
            }
            if c.busy {
                return Ok(());
            }
            if c.state == State::Mqtt {
                let sid = c.sid.unwrap();
                self.pump(sid);
            }
            if !self.step(id)? && !self.net.get_mut(&id).unwrap().read()? {
                return Ok(());
            }
        }
        self.dirty.push(id);
        Ok(())
    }
    fn go(&mut self, id: Id) {
        if self.drive(id).is_err() {
            self.close(id);
        }
    }
    fn gauges(&self) -> (usize, usize, usize, usize, usize) {
        let (mut mqtt, mut subs) = (0, 0);
        for s in self.sessions.values() {
            mqtt += usize::from(s.level != 0 && s.link.is_some());
            subs += s.filters.len();
        }
        let (mut queued, mut bytes) = (0, 0);
        for c in self.net.values() {
            queued += c.out.len();
            bytes += c.bytes;
        }
        (self.tokens.len(), mqtt, subs, queued, bytes)
    }
    fn sample_stats(&mut self) {
        let ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if self
            .history
            .back()
            .is_some_and(|row| row[0] / 1000 == ms / 1000)
        {
            return;
        }
        let stats = &self.stats;
        while self.history.len() > 1 && self.history[1][0] <= ms.saturating_sub(300_000) {
            self.history.pop_front();
        }
        let (ps, mq, subs, depth, bytes) = self.gauges();
        self.history.push_back([
            ms,
            stats.published,
            stats.sent,
            stats.pub_bytes,
            stats.sent_bytes,
            stats.sub_ops,
            stats.send_us,
            ps as u64,
            mq as u64,
            subs as u64,
            depth as u64,
            bytes as u64,
            stats.dropped,
            stats.rejected,
            self.dispatch_ns,
        ]);
    }
    fn tick(&mut self) {
        if self.cfg.server.bind_stats.is_some() {
            self.sample_stats();
        }
        let mut drop = vec![];
        let mut ping = vec![];
        for (&id, c) in &mut self.net {
            if c.dead
                || (!c.out.is_empty() || c.tls.as_ref().is_some_and(|t| t.wants_write()))
                    && c.write.elapsed() >= self.timeout
            {
                drop.push(id);
            } else if c.keep.is_some_and(|k| c.last.elapsed() >= k) {
                if c.state == State::Push {
                    ping.push(id);
                    c.last = Instant::now();
                } else {
                    drop.push(id);
                }
            }
        }
        for id in drop {
            self.close(id);
        }
        for id in ping {
            self.status(id, 0);
        }
        let ids: Vec<_> = self
            .sessions
            .iter()
            .filter(|(_, s)| s.link.is_none())
            .map(|(&id, _)| id)
            .collect();
        for id in ids {
            self.expire(id);
        }
    }
    fn page(&self, req: &[u8]) -> Vec<u8> {
        let (code, mime, b) = if req.starts_with(b"GET /logo.png ") {
            (
                "200 OK",
                "image/png",
                include_bytes!("../../logo.png").to_vec(),
            )
        } else if req.starts_with(b"GET /metrics ")
            || req.starts_with(b"GET /stats ")
            || req.starts_with(b"GET /stats?history=1 ")
        {
            let (ps, mq, subs, depth, bytes) = self.gauges();
            let snapshot = Snapshot {
                dispatch_max_60s_ns: u64::try_from(self.dispatch.peak(Instant::now()).as_nanos())
                    .unwrap_or(u64::MAX),
                psrt: ps,
                mqtt: mq,
                subscriptions: subs,
                queued: depth,
                bytes,
                stats: &self.stats,
                peers: self.rep.as_ref().map(|r| r.status()),
                hostname: &self.hostname,
                version: env!("CARGO_PKG_VERSION"),
                uptime: self.started.elapsed().as_secs(),
                history: req
                    .starts_with(b"GET /stats?history=1 ")
                    .then_some(&self.history),
            };
            if req.starts_with(b"GET /metrics ") {
                (
                    "200 OK",
                    "text/plain; version=0.0.4; charset=utf-8",
                    snapshot.prometheus(),
                )
            } else {
                (
                    "200 OK",
                    "application/json",
                    serde_json::to_vec(&snapshot).unwrap(),
                )
            }
        } else if req.starts_with(b"GET / ") || req.starts_with(b"GET /?") {
            (
                "200 OK",
                "text/html; charset=utf-8",
                include_bytes!("../../index.html").to_vec(),
            )
        } else {
            ("404 Not Found", "text/plain", vec![])
        };
        let mut out=format!("HTTP/1.1 {code}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\n\r\n",b.len()).into_bytes();
        out.extend(b);
        out
    }
}
#[derive(serde::Serialize)]
struct Snapshot<'a> {
    dispatch_max_60s_ns: u64,
    psrt: usize,
    mqtt: usize,
    subscriptions: usize,
    queued: usize,
    bytes: usize,
    stats: &'a Stats,
    peers: Option<serde_json::Value>,
    hostname: &'a str,
    version: &'static str,
    uptime: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    history: Option<&'a VecDeque<[u64; 15]>>,
}

fn read_hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "unknown".into())
}

#[path = "metrics.rs"]
mod metrics;
struct Paths(Vec<PathBuf>);
impl Drop for Paths {
    fn drop(&mut self) {
        for p in &self.0 {
            let _ = std::fs::remove_file(p);
        }
    }
}
pub(super) type Init = fn(&Config) -> Result<Option<Box<dyn Replica>>>;
fn accept(h: &mut Hub, l: &Listener, poll: &Poll, mut seq: usize) -> Result<usize> {
    let timeout = h.timeout;
    loop {
        let (mut socket, state, secure) = match l.accept() {
            Ok(v) => v,
            Err(e) if would(&e) => break,
            Err(e) => return Err(e.into()),
        };
        if h.net.len()
            >= h.cfg
                .server
                .max_sessions
                .unwrap_or(65536)
                .saturating_mul(2)
                .saturating_add(16)
        {
            continue;
        }
        seq += 1;
        let i = Interest::READABLE | Interest::WRITABLE;
        match &mut socket {
            Socket::Tcp(s) => poll.registry().register(s, Token(seq), i)?,
            Socket::Unix(s) => poll.registry().register(s, Token(seq), i)?,
        }
        let mut c = Conn {
            socket,
            tls: None,
            state,
            sid: None,
            input: vec![],
            out: VecDeque::new(),
            pos: 0,
            bytes: 0,
            write: Instant::now(),
            last: Instant::now(),
            keep: Some(timeout),
            max: usize::MAX,
            window: 65535,
            aliases: HashMap::new(),
            closing: false,
            dead: false,
            busy: false,
            repl: None,
        };
        if secure {
            c.tls(h.tls.as_ref())?;
        }
        h.net.insert(seq, c);
    }
    Ok(seq)
}
struct Sockets {
    ls: HashMap<Id, Listener>,
    udp: HashMap<Id, UdpSocket>,
    seq: usize,
    paths: Paths,
}
struct Security {
    acl: Arc<Access>,
    tls: Option<Arc<rustls::ServerConfig>>,
}
impl Security {
    fn load(cfg: &Config) -> Result<Self> {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .map_err(|_| anyhow::anyhow!("provider"))?;
        Ok(Self {
            acl: Arc::new(Access::read(cfg)?),
            tls: cfg.tls()?,
        })
    }
}
pub(super) struct Bound(Poll, Sockets, Security);

pub(super) fn prebind(cfg: &Config) -> Result<Bound> {
    let poll = Poll::new()?;
    let security = Security::load(cfg)?;
    let sockets = bind(cfg, &poll, false, true)?;
    Ok(Bound(poll, sockets, security))
}

// PSRT leaves its socket behind on service shutdown. Never replace a
// listener, symlink or regular file, even when running as the launcher.
fn eva_listener(path: &str) -> Result<UnixListener> {
    use std::fs;
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
    let listener = match UnixListener::bind(path) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            let old = fs::symlink_metadata(path)?;
            ensure!(old.file_type().is_socket(), "not a socket: {path}");
            ensure!(
                matches!(UnixStream::connect(path), Err(ref err) if err.kind()==std::io::ErrorKind::ConnectionRefused),
                "busy socket: {path}"
            );
            let now = fs::symlink_metadata(path)?;
            ensure!(
                old.ino() == now.ino() && old.dev() == now.dev(),
                "socket changed: {path}"
            );
            fs::remove_file(path)?;
            UnixListener::bind(path)?
        }
        Err(e) => return Err(e.into()),
    };
    fs::set_permissions(path, fs::Permissions::from_mode(0o770))?;
    Ok(listener)
}
fn bind(cfg: &Config, poll: &Poll, test: bool, eva: bool) -> Result<Sockets> {
    let mut ls = HashMap::new();
    let mut udp = HashMap::new();
    let mut seq = 1usize;
    let mut paths = Paths(vec![]);
    let mut specs = vec![];
    for x in cfg.proto.bind.all() {
        specs.push((x, State::Hello, false));
    }
    if let Some(m) = &cfg.mqtt {
        ensure!(
            m.bind.all().is_empty() || cfg.proto.allow_no_tls,
            "plaintext disabled"
        );
        for x in m.bind.all() {
            specs.push((x, State::Connect, false));
        }
        for x in m.bind_tls.all() {
            specs.push((x, State::Connect, true));
        }
    }
    if let Some(w) = &cfg.server.bind_stats {
        specs.push((w, State::Web, false));
    }
    ensure!(
        !specs.is_empty() || !cfg.proto.bind_udp.all().is_empty(),
        "no listeners"
    );
    for (x, m, t) in specs {
        if x.starts_with('/') && m == State::Hello {
            if test {
                continue;
            }
            let mut s = if eva {
                eva_listener(x)?
            } else {
                UnixListener::bind(x)?
            };
            paths.0.push(x.into());
            poll.registry()
                .register(&mut s, Token(seq), Interest::READABLE)?;
            ls.insert(seq, Listener::Unix(s));
        } else {
            let addr = x.parse()?;
            if test {
                continue;
            }
            let mut s = TcpListener::bind(addr)?;
            poll.registry()
                .register(&mut s, Token(seq), Interest::READABLE)?;
            ls.insert(seq, Listener::Tcp(s, m, t));
        }
        seq += 1;
    }
    for x in cfg.proto.bind_udp.all() {
        let addr = x.parse()?;
        if test {
            continue;
        }
        let mut s = UdpSocket::bind(addr)?;
        poll.registry()
            .register(&mut s, Token(seq), Interest::READABLE)?;
        udp.insert(seq, s);
        seq += 1;
    }
    Ok(Sockets {
        ls,
        udp,
        seq,
        paths,
    })
}
fn completed(h: &mut Hub, done: &DefaultReceiver<(u64, Done)>, udp: &HashMap<Id, UdpSocket>) {
    while let Ok((g, r)) = done.try_recv() {
        if g != h.generation {
            continue;
        }
        match r {
            Done::Udp(i, a, Ok((m, ack))) => {
                if h.route(m, 0, false) && ack {
                    let _ = udp[&i].send_to(&[238, 170, 1, 0, 1], a);
                }
            }
            Done::Udp(..) => h.stats.rejected += 1,
            Done::Ps(id, ref x) if x.is_err() => h.close(id),
            Done::Ps(id, _) | Done::Mqtt(id, _) => {
                let Some(c) = h.net.get_mut(&id) else {
                    continue;
                };
                c.busy = false;
                let ok = match r {
                    Done::Ps(_, v) => v.and_then(|u| h.login(id, u)),
                    Done::Mqtt(_, v) => v.and_then(|l| h.mqtt_login(id, l)),
                    Done::Udp(..) => unreachable!(),
                };
                if ok.is_err() { h.close(id) } else { h.go(id) }
            }
        }
    }
}
fn print_version() {
    println!(
        "waved {} fips={}",
        env!("CARGO_PKG_VERSION"),
        cfg!(feature = "fips")
    );
}

pub fn run(init: Init) -> Result<()> {
    if std::env::args().nth(1).as_deref() == Some("--eva-svc") {
        ensure!(
            std::env::args().count() == 2,
            "--eva-svc takes no other options"
        );
        return super::eva::launch(init);
    }
    let mut log =
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"));
    log.format_target(false)
        .format_module_path(false)
        .write_style(env_logger::WriteStyle::Never);
    if std::env::var_os("INVOCATION_ID").is_some_and(|s| !s.is_empty()) {
        log.format(|b, r| writeln!(b, "{} {}", r.level(), r.args()));
    }
    log.init();
    let mut args = std::env::args().skip(1);
    let mut path = None;
    let mut test = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-C" | "--config" => path = Some(PathBuf::from(args.next().context("missing path")?)),
            "--check" => test = true,
            "--version" => {
                print_version();
                return Ok(());
            }
            _ => bail!("usage: waved --eva-svc | [-C FILE] [--check | --version]"),
        }
    }
    serve(init, Config::load(path)?, test, Arc::default(), None)
}
pub(super) fn serve(
    init: Init,
    cfg: Config,
    test: bool,
    stop: Arc<AtomicBool>,
    service: Option<(Bound, tokio::sync::oneshot::Sender<()>)>,
) -> Result<()> {
    let started = Instant::now();
    let (security, bound) = if let Some((Bound(poll, sockets, security), tx)) = service {
        (security, Some((poll, sockets, tx)))
    } else {
        (Security::load(&cfg)?, None)
    };
    let Security { acl, tls } = security;
    if let Some(rt) = &cfg.rt {
        rt.configure(test)?;
    }
    let rep = init(&cfg)?;
    let workers = cfg.server.workers.unwrap_or(1);
    let (poll, sockets, ready) = if let Some((poll, sockets, tx)) = bound {
        (poll, sockets, Some(tx))
    } else {
        let poll = Poll::new()?;
        let sockets = bind(&cfg, &poll, test, false)?;
        (poll, sockets, None)
    };
    let Sockets {
        ls,
        udp,
        seq,
        mut paths,
    } = sockets;
    if test {
        return Ok(());
    }
    if let Some(p) = &cfg.server.pid_file {
        let mut f = std::fs::File::create_new(p)?;
        paths.0.push(p.into());
        writeln!(f, "{}", std::process::id())?;
    }

    let reload = Arc::new(AtomicBool::new(false));
    if ready.is_none() {
        for sig in [SIGINT, SIGTERM] {
            signal_hook::flag::register(sig, stop.clone())?;
        }
        signal_hook::flag::register(SIGHUP, reload.clone())?;
    }
    let (todo, done) = pool(workers, Waker::new(poll.registry(), Token(0))?);
    let timeout = Duration::from_secs_f64(cfg.proto.timeout.unwrap_or(10.));
    let h = Hub {
        dispatch: super::DispatchWindow::default(),
        hostname: read_hostname(),
        cfg,
        tls,
        acl,
        timeout,
        rep,
        todo,
        dirty: vec![],
        net: HashMap::new(),
        tree: Tree::default(),
        tokens: HashMap::new(),
        names: HashMap::new(),
        sessions: HashMap::new(),
        generation: 0,
        stats: Stats::default(),
        dispatch_ns: 0,
        started,
        history: {
            let mut rows = VecDeque::with_capacity(302);
            rows.push_back([0; 15]);
            rows
        },
    };
    log::info!(
        "WAVE_READY workers={workers} fips={}",
        cfg!(feature = "fips")
    );
    if let Some(tx) = ready {
        tx.send(())
            .map_err(|()| anyhow::anyhow!("launcher stopped"))?;
    }
    event_loop(
        h,
        poll,
        Sockets {
            ls,
            udp,
            seq,
            paths,
        },
        &done,
        &stop,
        &reload,
    )
}
fn event_loop(
    mut h: Hub,
    mut poll: Poll,
    sockets: Sockets,
    done: &DefaultReceiver<(u64, Done)>,
    stop: &AtomicBool,
    reload: &AtomicBool,
) -> Result<()> {
    let Sockets {
        ls,
        udp,
        mut seq,
        paths: _paths,
    } = sockets;
    let mut events = Events::with_capacity(256);
    let mut tick = Instant::now();
    let mut buf = vec![0; 65536];
    while !stop.load(Ordering::Relaxed) {
        if reload.swap(false, Ordering::Relaxed) {
            match Access::read(&h.cfg) {
                Ok(a) => {
                    h.generation += 1;
                    h.acl = Arc::new(a);
                    let ids: Vec<_> = h
                        .net
                        .iter()
                        .filter(|(_, c)| c.sid.is_some() || c.busy)
                        .map(|(&i, _)| i)
                        .collect();
                    for id in ids {
                        h.close(id);
                    }
                    log::info!("access reloaded; reauthentication required");
                }
                Err(_) => log::warn!("access reload rejected"),
            }
        }
        if tick.elapsed() >= Duration::from_millis(100) {
            tick = Instant::now();
            h.tick();
        }
        let wait = if h.dirty.is_empty() { 100 } else { 0 };
        if let Err(e) = poll.poll(&mut events, Some(Duration::from_millis(wait))) {
            if e.kind() == ErrorKind::Interrupted {
                continue;
            }
            return Err(e.into());
        }
        for e in &events {
            let id = e.token().0;
            if id == 0 {
                continue;
            }
            if let Some(l) = ls.get(&id) {
                seq = accept(&mut h, l, &poll, seq)?;
            } else if let Some(u) = udp.get(&id) {
                while let Ok((n, addr)) = u.recv_from(&mut buf) {
                    if n > h.cfg.proto.udp_frame_size.unwrap_or(8192) as usize
                        || h.todo
                            .try_send(Task(
                                h.acl.clone(),
                                h.generation,
                                Work::Udp(id, addr, buf[..n].to_vec(), h.cfg.proto.allow_no_tls),
                            ))
                            .is_err()
                    {
                        h.stats.dropped += 1;
                    }
                }
            } else {
                h.go(id);
            }
        }
        completed(&mut h, done, &udp);
        for id in std::mem::take(&mut h.dirty) {
            h.go(id);
        }
    }
    log::info!("stopped");
    Ok(())
}

#[cfg(test)]
mod eva_tests {
    use super::*;
    #[test]
    fn only_reuse_stale_sockets() {
        let dir = std::env::temp_dir().join(format!("wave-socket-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("test.sock");
        let p = path.to_str().unwrap();
        std::fs::write(p, b"keep").unwrap();
        assert!(eva_listener(p).is_err());
        assert_eq!(std::fs::read(p).unwrap(), b"keep");
        std::fs::remove_file(p).unwrap();
        let live = eva_listener(p).unwrap();
        assert!(eva_listener(p).is_err());
        drop(live);
        let link = dir.join("link.sock");
        std::os::unix::fs::symlink(p, &link).unwrap();
        assert!(eva_listener(link.to_str().unwrap()).is_err());
        drop(eva_listener(p).unwrap());
        std::fs::remove_file(link).unwrap();
        std::fs::remove_file(p).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
