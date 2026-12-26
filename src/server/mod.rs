#![forbid(unsafe_code)]
pub mod config;
mod eva;
mod mqtt;
mod net;
mod rt;
mod tree;
pub mod wire;
use anyhow::{Context, Result, bail, ensure};
use config::{Access, Config};
use net::{Conn, State, Task};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tree::{Tree, covers, normalize};
use wire::{Login, Msg, Props, Read, connect, enc, packet, ps_len, split, udp, var};
pub trait Replica {
    fn send(&mut self, msg: &Msg);
    fn status(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
}
type Id = usize;
#[derive(Default)]
struct Sub {
    qos: u8,
    local: bool,
    ident: Option<usize>,
}
struct Delivery {
    msg: Msg,
    q: u8,
    ids: Vec<usize>,
}
struct Out {
    delivery: Delivery,
    rel: bool,
}
#[derive(Default)]
struct Session {
    user: String,
    client: String,
    link: Option<Id>,
    data: Option<Id>,
    token: Option<[u8; 32]>,
    level: u8,
    filters: HashMap<String, Sub>,
    will: Option<Msg>,
    delay: u32,
    fire: Option<Instant>,
    ttl: u32,
    until: Option<Instant>,
    pending: VecDeque<Delivery>,
    sent: BTreeMap<u16, Out>,
    incoming: HashMap<u16, Msg>,
    incoming_bytes: usize,
    seq: u16,
    bytes: usize,
}
#[derive(Default, serde::Serialize, Clone)]
struct Stats {
    published: u64,
    sent: u64,
    pub_bytes: u64,
    sent_bytes: u64,
    sub_ops: u64,
    dropped: u64,
    rejected: u64,
    send_us: u64,
}
// Keep only candidates for the rolling maximum, newest and smallest last.
#[derive(Default)]
struct DispatchWindow(VecDeque<(Instant, Duration)>);

impl DispatchWindow {
    fn record(&mut self, now: Instant, elapsed: Duration) {
        self.expire(now);
        while self.0.back().is_some_and(|&(_, v)| v <= elapsed) {
            self.0.pop_back();
        }
        self.0.push_back((now, elapsed));
    }
    fn expire(&mut self, now: Instant) {
        while self
            .0
            .front()
            .is_some_and(|&(t, _)| now.duration_since(t) >= Duration::from_secs(60))
        {
            self.0.pop_front();
        }
    }
    fn peak(&self, now: Instant) -> Duration {
        self.0
            .iter()
            .find(|(t, _)| now.duration_since(*t) < Duration::from_secs(60))
            .map_or(Duration::ZERO, |&(_, v)| v)
    }
}
struct Hub {
    dispatch: DispatchWindow,
    cfg: Config,
    acl: Arc<Access>,
    tls: Option<Arc<rustls::ServerConfig>>,
    net: HashMap<Id, Conn>,
    sessions: HashMap<Id, Session>,
    tokens: HashMap<[u8; 32], Id>,
    names: HashMap<String, Id>,
    tree: Tree,
    stats: Stats,
    hostname: String,
    started: Instant,
    history: VecDeque<[u64; 15]>,
    dispatch_ns: u64,
    rep: Option<Box<dyn Replica>>,
    dirty: Vec<Id>,
    todo: rtsc::channel::DefaultSender<Task>,
    generation: u64,
    timeout: Duration,
}
impl Hub {
    fn record_dispatch(&mut self, start: Instant) {
        let now = Instant::now();
        let elapsed = now.duration_since(start);
        self.stats.send_us += u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        self.dispatch_ns = self
            .dispatch_ns
            .saturating_add(u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX));
        self.dispatch.record(now, elapsed);
    }
    fn queue(&mut self, id: Id, b: Vec<u8>) -> bool {
        let Some(c) = self.net.get_mut(&id) else {
            return false;
        };
        let s = &self.cfg.server;
        if c.dead {
            return false;
        }
        if c.out.len() >= s.data_queue
            || c.bytes.saturating_add(b.len()) > s.queue_bytes.unwrap_or(16 << 20)
            || b.len() > c.max
        {
            log::warn!("queue overflow: closing channel {id}");
            c.dead = true;
            self.stats.dropped += 1;
            self.dirty.push(id);
            return false;
        }
        if c.out.is_empty() {
            c.write = Instant::now();
            self.dirty.push(id);
        }
        c.bytes += b.len();
        c.out.push_back(b);
        true
    }
    fn status(&mut self, id: Id, code: u8) {
        self.queue(id, vec![code]);
    }
    fn del(&mut self, sid: Id) {
        if let Some(s) = self.sessions.remove(&sid) {
            if let Some(tok) = s.token {
                self.tokens.remove(&tok);
            }
            if let Some(d) = s.data {
                self.net.remove(&d);
            }
            if !s.client.is_empty() {
                self.names.remove(&s.client);
            }
            for f in s.filters.keys() {
                self.tree.edit(f, sid, false);
            }
        }
    }
    fn close(&mut self, id: Id) {
        let Some(c) = self.net.remove(&id) else {
            return;
        };
        let Some(sid) = c.sid else { return };
        let Some(s) = self.sessions.get_mut(&sid) else {
            return;
        };
        if s.data == Some(id) {
            s.data = None;
            return;
        }
        if s.link != Some(id) {
            return;
        }
        s.link = None;
        if s.level == 0 {
            self.del(sid);
            return;
        }
        let now = Instant::now();
        s.until = Some(now + Duration::from_secs(s.ttl.into()));
        if s.will.is_some() {
            s.fire = Some(now + Duration::from_secs(s.delay.min(s.ttl).into()));
        }
        if s.ttl == 0 {
            self.expire(sid);
        }
    }
    fn expire(&mut self, sid: Id) {
        let Some(s) = self.sessions.get_mut(&sid) else {
            return;
        };
        let now = Instant::now();
        let gone = s.until.is_some_and(|t| t <= now);
        let will = if s.fire.is_some_and(|t| t <= now) {
            s.fire = None;
            s.will
                .take()
                .filter(|w| self.acl.allow(&s.user, &w.name, true))
        } else {
            None
        };
        if gone {
            self.del(sid);
        }
        if let Some(w) = will {
            self.route(w, sid, false);
        }
    }
    fn edit(&mut self, sid: Id, t: String, sub: Option<Sub>) {
        let s = self.sessions.get_mut(&sid).unwrap();
        self.stats.sub_ops += 1;
        self.tree.edit(&t, sid, sub.is_some());
        if let Some(a) = sub {
            s.filters.insert(t, a);
        } else {
            s.filters.remove(&t);
        }
    }
    fn valid(&self, t: &str) -> bool {
        t.len() <= self.cfg.server.max_topic_length
            && t.split('/').count() <= self.cfg.server.max_topic_depth
    }
    fn route(&mut self, m: Msg, src: Id, replicated: bool) -> bool {
        if m.data.len() > self.cfg.server.max_pub_size || !self.valid(&m.name) || m.expired() {
            return false;
        }
        let now = Instant::now();
        let mut actions = vec![];
        for sid in self.tree.find(&m.name) {
            let s = &self.sessions[&sid];
            if !self.acl.allow(&s.user, &m.name, false) {
                continue;
            }
            if s.level == 0 {
                if let Some(d) = s.data {
                    actions.push((sid, d, None));
                }
                continue;
            }
            let mut q = None;
            let mut ids = vec![];
            for (f, v) in &s.filters {
                if (src != sid || !v.local) && covers(f, &m.name) {
                    q = Some(q.unwrap_or(0).max(v.qos));
                    if let Some(i) = v.ident {
                        ids.push(i);
                    }
                }
            }
            let Some(q) = q.map(|x| x.min(m.qos)) else {
                continue;
            };
            if q == 0 && s.link.is_none() {
                continue;
            }
            if q > 0
                && (s.sent.len() + s.pending.len() >= self.cfg.server.data_queue
                    || s.bytes + m.data.len() + m.name.len() + m.props.len()
                        > self.cfg.server.queue_bytes.unwrap_or(16 << 20))
            {
                self.stats.rejected += 1;
                return false;
            }
            actions.push((
                sid,
                s.link.unwrap_or(0),
                Some(Delivery {
                    msg: m.clone(),
                    q,
                    ids,
                }),
            ));
        }
        self.stats.published += 1;
        self.stats.pub_bytes += m.data.len() as u64;
        for (sid, id, d) in actions {
            let sent = match d {
                None => self.queue(id, m.psrt()),
                Some(d) if d.q == 0 => {
                    self.queue(id, m.mqtt(self.sessions[&sid].level, 0, 0, &d.ids))
                }
                Some(d) => {
                    let s = self.sessions.get_mut(&sid).unwrap();
                    s.bytes += cost(&m);
                    s.pending.push_back(d);
                    self.pump(sid);
                    continue;
                }
            };
            if sent {
                self.stats.sent += 1;
                self.stats.sent_bytes += m.data.len() as u64;
                self.record_dispatch(now);
            }
        }
        if !replicated && let Some(r) = &mut self.rep {
            r.send(&m);
        }
        true
    }
    fn pump(&mut self, sid: Id) {
        loop {
            let s = self.sessions.get_mut(&sid).unwrap();
            let Some(id) = s.link else { return };
            let Some(conn) = self.net.get(&id) else {
                return;
            };
            if s.sent.len() >= conn.window || conn.out.len() >= self.cfg.server.data_queue {
                return;
            }
            let Some(d) = s.pending.pop_front() else {
                return;
            };
            if d.msg.expired() || !self.acl.allow(&s.user, &d.msg.name, false) {
                s.bytes -= cost(&d.msg);
                continue;
            }
            loop {
                s.seq = s.seq.wrapping_add(1);
                if s.seq != 0 && !s.sent.contains_key(&s.seq) {
                    break;
                }
            }
            let start = Instant::now();
            let b = d.msg.mqtt(s.level, d.q, s.seq, &d.ids);
            self.stats.sent += 1;
            self.stats.sent_bytes += d.msg.data.len() as u64;
            s.sent.insert(
                s.seq,
                Out {
                    delivery: d,
                    rel: false,
                },
            );
            self.record_dispatch(start);
            if !self.queue(id, b) {
                return;
            }
        }
    }
    fn ps(&mut self, id: Id, bytes: &[u8]) -> Result<()> {
        let conn = &self.net[&id];
        let sid = conn.sid.context("unbound")?;
        let session = &self.sessions[&sid];
        if let Some(topic) = self.net.get_mut(&id).unwrap().repl.take() {
            ensure!(bytes[0] == 127, "priority");
            let m = Msg::new(topic, &bytes[13..], 0, Props::default());
            let ok = self.route(m, sid, true);
            self.status(id, if ok { 1 } else { 255 });
            return Ok(());
        }
        match bytes[0] {
            0 => self.status(id, 1),
            255 => {
                self.status(id, 1);
                self.net.get_mut(&id).unwrap().closing = true;
            }
            1 => {
                ensure!(bytes[1] == 127, "priority");
                let (topic, d) = split(&bytes[6..])?;
                let name = normalize(topic, false)?;
                if self.acl.allow(&session.user, &name, true) {
                    let ok = self.route(Msg::new(name, d, 0, Props::default()), sid, false);
                    self.status(id, if ok { 1 } else { 255 });
                } else {
                    self.status(id, 254);
                }
            }
            2 | 3 => {
                let ts = ps_filters(&bytes[5..])?;
                let remaining = self
                    .cfg
                    .server
                    .max_subscriptions
                    .unwrap_or(65536)
                    .saturating_sub(session.filters.len());
                // Only count distinct additions when the entire batch might not fit.
                if bytes[0] == 2
                    && (ts.iter().any(|topic| {
                        !self.valid(topic) || !self.acl.allow(&session.user, topic, false)
                    }) || (ts.len() > remaining
                        && ts
                            .iter()
                            .filter(|t| !session.filters.contains_key(*t))
                            .collect::<HashSet<_>>()
                            .len()
                            > remaining))
                {
                    self.status(id, 254);
                } else {
                    for topic in ts {
                        self.edit(sid, topic, (bytes[0] == 2).then(Sub::default));
                    }
                    self.status(id, 1);
                }
            }
            17 => {
                ensure!(
                    self.net[&id].tls.is_some()
                        && self.rep.is_some()
                        && self
                            .acl
                            .rules
                            .get(&session.user)
                            .is_some_and(|a| a.replicator),
                    "peer"
                );
                let name = normalize(std::str::from_utf8(&bytes[5..])?, false)?;
                ensure!(self.valid(&name), "topic");
                if self.tree.find(&name).iter().any(|x| {
                    let v = &self.sessions[x];
                    (v.data.is_some() || v.level != 0 && v.link.is_some())
                        && self.acl.allow(&v.user, &name, false)
                }) {
                    self.net.get_mut(&id).unwrap().repl = Some(name);
                    self.status(id, 2);
                } else {
                    self.status(id, 224);
                }
            }
            _ => bail!("operation"),
        }
        Ok(())
    }
}
fn cost(m: &Msg) -> usize {
    m.name.len() + m.data.len() + m.props.len()
}
pub use net::run;

#[cfg(test)]
mod dispatch_tests {
    use super::{DispatchWindow, Duration, Instant};
    #[test]
    fn exact_expiry_and_idle() {
        let mut w = DispatchWindow::default();
        let t = Instant::now();
        let at = |s| t + Duration::from_secs(s);
        let ns = Duration::from_nanos;
        assert_eq!(w.peak(t), Duration::ZERO);
        w.record(t, ns(950));
        w.record(at(10), ns(200));
        w.record(at(15), ns(450));
        assert_eq!(w.peak(at(60).checked_sub(ns(1)).unwrap()), ns(950));
        assert_eq!(w.peak(at(60)), ns(450));
        w.record(at(61), ns(450));
        assert_eq!(w.peak(at(75)), ns(450));
        assert_eq!(w.peak(at(121)), Duration::ZERO);
    }
}

fn ps_filters(body: &[u8]) -> Result<Vec<String>> {
    // PSRT bulk clients may terminate every filter, including the last, with NUL.
    body.split(|x| *x == 0)
        .filter(|p| !p.is_empty())
        .map(|p| normalize(std::str::from_utf8(p)?, true))
        .collect()
}

#[cfg(test)]
mod ps_filter_tests {
    use super::ps_filters;

    #[test]
    fn ignore_empty_entries_only() {
        assert_eq!(ps_filters(b"NODE/ST/+\0").unwrap(), ["NODE/ST/+"]);
        assert_eq!(ps_filters(b"\0a\0\0b/#\0\0").unwrap(), ["a", "b/#"]);
        assert_eq!(ps_filters(b"a\0b").unwrap(), ["a", "b"]);
        assert_eq!(ps_filters(b"\0\0").unwrap(), Vec::<String>::new());
        assert_eq!(ps_filters(b"").unwrap(), Vec::<String>::new());
        assert!(ps_filters(b"a\0\0bad/#/x\0").is_err());
        assert!(ps_filters(b"a\0\xff\0").is_err());
    }
}
