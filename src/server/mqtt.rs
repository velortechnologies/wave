use super::{
    Context, Duration, HashSet, Hub, Id, Login, Msg, Read, Result, State, Sub, bail, cost, enc,
    ensure, normalize, packet,
};
fn ack(op: u8, id: u16) -> Vec<u8> {
    packet(op, &id.to_be_bytes())
}
impl Hub {
    pub(super) fn mqtt_login(&mut self, id: Id, login: Login) -> Result<()> {
        let lvl = login.lvl;
        let mut denied = login.denied;
        if let Some(&old) = self.names.get(&login.name)
            && self.sessions[&old].user != login.user
        {
            denied = if lvl == 5 { 135 } else { 5 }
        }
        if denied != 0 {
            self.queue(
                id,
                packet(32, &[0, denied, 0][..if lvl == 5 { 3 } else { 2 }]),
            );
            self.net.get_mut(&id).unwrap().closing = true;
            return Ok(());
        }
        if let Some(&old) = self.names.get(&login.name) {
            if let Some(link) = self.sessions[&old].link {
                self.close(link);
            }
            self.expire(old);
            if login.clean {
                self.del(old);
            }
        }
        ensure!(
            self.names.contains_key(&login.name)
                || self.sessions.len() < self.cfg.server.max_sessions.unwrap_or(65536),
            "session limit"
        );
        let sid = *self.names.entry(login.name.clone()).or_insert(id);
        let resumed = self.sessions.contains_key(&sid);
        let session = self.sessions.entry(sid).or_default();
        session.link = Some(id);
        session.level = lvl;
        session.user = login.user;
        session.client = login.name;
        session.will = login.will;
        session.delay = login.delay;
        session.fire = None;
        session.until = None;
        let cap = self.cfg.server.session_ttl.unwrap_or(86400);
        session.ttl = if lvl == 5 {
            login.opts.session.unwrap_or(0).min(cap)
        } else if login.clean {
            0
        } else {
            cap
        };
        let conn = self.net.get_mut(&id).unwrap();
        conn.sid = Some(sid);
        conn.state = State::Mqtt;
        conn.max = login.opts.limit.unwrap_or(268_435_455);
        conn.window = login.opts.receive.unwrap_or(65535) as usize;
        conn.keep = if login.keep == 0 {
            None
        } else {
            Some(Duration::from_millis(u64::from(login.keep) * 1500))
        };
        let mut body = vec![u8::from(resumed && lvl != 3), 0];
        if lvl == 5 {
            let mut properties = vec![37, 0, 42, 0, 34, 0, 32];
            if session.client == format!("wave-{id:x}") {
                properties.push(18);
                properties.extend((u16::try_from(session.client.len())?).to_be_bytes());
                properties.extend(session.client.as_bytes());
            }
            if login.opts.session.unwrap_or(0) > cap {
                properties.push(17);
                properties.extend(cap.to_be_bytes());
            }
            enc(&mut body, properties.len());
            body.extend(properties);
        }
        let mut replay = vec![];
        for (&i, o) in &session.sent {
            let d = &o.delivery;
            if o.rel {
                replay.push(ack(98, i));
            } else if !d.msg.expired() && self.acl.allow(&session.user, &d.msg.name, false) {
                let mut bytes = d.msg.mqtt(lvl, d.q, i, &d.ids);
                bytes[0] |= 8;
                replay.push(bytes);
            }
        }
        self.queue(id, packet(32, &body));
        for bytes in replay {
            self.queue(id, bytes);
        }
        self.pump(sid);
        Ok(())
    }
    pub(super) fn mqtt(&mut self, id: Id, op: u8, bytes: &[u8]) -> Result<()> {
        let sid = self.net[&id].sid.unwrap();
        let session = &self.sessions[&sid];
        let lvl = session.level;
        let mut reader = Read(bytes);
        match op {
            48..=63 => self.publish(id, op, bytes)?,
            64 | 80 | 98 | 112 => self.acknowledge(id, op, bytes)?,
            130 | 162 => self.subscription(id, op, bytes)?,
            192 if bytes.is_empty() => {
                self.queue(id, packet(208, &[]));
            }
            224 => {
                let session = self.sessions.get_mut(&sid).unwrap();
                let reason = if lvl == 5 && !bytes.is_empty() {
                    reader.u8()?
                } else {
                    0
                };
                if !reader.0.is_empty() {
                    let props = reader.props(lvl, &[17, 31, 38])?;
                    if let Some(t) = props.session {
                        ensure!(session.ttl != 0 || t == 0, "expiry");
                        session.ttl = t.min(self.cfg.server.session_ttl.unwrap_or(86400));
                    }
                }
                ensure!(reader.0.is_empty(), "disconnect");
                if reason != 4 {
                    session.will = None;
                }
                self.net.get_mut(&id).unwrap().closing = true;
            }
            _ => bail!("mqtt control"),
        }
        Ok(())
    }
    fn publish(&mut self, id: Id, op: u8, bytes: &[u8]) -> Result<()> {
        let sid = self.net[&id].sid.unwrap();
        let session = &self.sessions[&sid];
        let lvl = session.level;
        let mut reader = Read(bytes);
        if lvl == 5 && op & 1 != 0 {
            self.queue(id, packet(224, &[154, 0]));
            self.net.get_mut(&id).unwrap().closing = true;
            return Ok(());
        }
        let qos = (op >> 1) & 3;
        ensure!(qos < 3 && (qos != 0 || op & 8 == 0), "qos");
        let t = reader.str()?;
        let pid = if qos > 0 { reader.id()? } else { 0 };
        let props = reader.props(lvl, &[1, 2, 35, 8, 9, 38, 3])?;
        let aliases = &mut self.net.get_mut(&id).unwrap().aliases;
        let name = if let Some(alias) = props.alias {
            ensure!(alias <= 32, "alias");
            if t.is_empty() {
                aliases.get(&alias).context("alias")?.clone()
            } else {
                let n = normalize(t, false)?;
                aliases.insert(alias, n.clone());
                n
            }
        } else {
            normalize(t, false)?
        };
        ensure!(
            self.valid(&name) && self.acl.allow(&session.user, &name, true),
            "access"
        );
        let m = Msg::new(name, reader.0, qos, props);
        if qos == 2 {
            let session = self.sessions.get_mut(&sid).unwrap();
            ensure!(
                session.incoming.len() < self.cfg.server.data_queue
                    || session.incoming.contains_key(&pid),
                "full"
            );
            if let std::collections::hash_map::Entry::Vacant(slot) = session.incoming.entry(pid) {
                ensure!(
                    cost(&m) + session.incoming_bytes
                        <= self.cfg.server.queue_bytes.unwrap_or(16 << 20),
                    "full"
                );
                session.incoming_bytes += cost(&m);
                slot.insert(m);
            }
            self.queue(id, ack(80, pid));
        } else {
            ensure!(m.expired() || self.route(m, sid, false), "full");
            if qos == 1 {
                self.queue(id, ack(64, pid));
            }
        }
        Ok(())
    }
    fn acknowledge(&mut self, id: Id, op: u8, bytes: &[u8]) -> Result<()> {
        let sid = self.net[&id].sid.unwrap();
        let session = &self.sessions[&sid];
        let lvl = session.level;
        let mut reader = Read(bytes);
        let pid = reader.id()?;
        let reason = if lvl == 5 && !reader.0.is_empty() {
            reader.u8()?
        } else {
            0
        };
        if !reader.0.is_empty() {
            reader.props(lvl, &[31, 38])?;
        }
        ensure!(reader.0.is_empty(), "ack");
        let session = self.sessions.get_mut(&sid).unwrap();
        if op == 98 {
            if let Some(m) = session.incoming.get(&pid).cloned() {
                ensure!(self.acl.allow(&session.user, &m.name, true), "access");
                ensure!(m.expired() || self.route(m.clone(), sid, false), "full");
                let session = self.sessions.get_mut(&sid).unwrap();
                session.incoming_bytes -= cost(&m);
                session.incoming.remove(&pid);
            }
            self.queue(id, ack(112, pid));
        } else if let Some(o) = session.sent.get_mut(&pid) {
            if op == 80 && reason < 128 {
                ensure!(o.delivery.q == 2, "pubrec");
                o.rel = true;
                self.queue(id, ack(98, pid));
            } else {
                ensure!(
                    (op == 64 && o.delivery.q == 1)
                        || (op == 112 && o.rel)
                        || (op == 80 && reason >= 128),
                    "ack phase"
                );
                let o = session.sent.remove(&pid).unwrap();
                session.bytes -= cost(&o.delivery.msg);
                self.pump(sid);
            }
        }
        Ok(())
    }
    fn subscription(&mut self, id: Id, op: u8, bytes: &[u8]) -> Result<()> {
        let sid = self.net[&id].sid.unwrap();
        let session = &self.sessions[&sid];
        let lvl = session.level;
        let mut reader = Read(bytes);
        let pid = reader.id()?;
        let sub = op == 130;
        let prop = reader.props(lvl, if sub { &[11, 38] } else { &[38] })?;
        let mut bytes = pid.to_be_bytes().to_vec();
        if lvl == 5 {
            bytes.push(0);
        }
        ensure!(!reader.0.is_empty(), "no filters");
        let mut edits = vec![];
        let remaining = self
            .cfg
            .server
            .max_subscriptions
            .unwrap_or(65536)
            .saturating_sub(session.filters.len());
        let mut additions = HashSet::new();
        while !reader.0.is_empty() {
            let t = normalize(reader.str()?, true)?;
            if sub {
                let opt = reader.u8()?;
                let qos = opt & 3;
                ensure!(
                    qos < 3 && if lvl == 5 { opt < 48 } else { opt < 3 },
                    "options"
                );
                if t.starts_with("$share/")
                    || !self.valid(&t)
                    || !self.acl.allow(&session.user, &t, false)
                    || (additions.len() >= remaining
                        && !session.filters.contains_key(&t)
                        && !additions.contains(&t))
                {
                    bytes.push(if lvl == 5 { 135 } else { 128 });
                } else {
                    // Only later entries need to know about this new slot.
                    if !reader.0.is_empty() && !session.filters.contains_key(&t) {
                        additions.insert(t.clone());
                    }
                    edits.push((
                        t,
                        Some(Sub {
                            qos,
                            local: opt & 4 != 0,
                            ident: prop.sub,
                        }),
                    ));
                    bytes.push(qos);
                }
            } else {
                if lvl == 5 {
                    bytes.push(if session.filters.contains_key(&t) {
                        0
                    } else {
                        17
                    });
                }
                edits.push((t, None));
            }
        }
        for (t, v) in edits {
            self.edit(sid, t, v);
        }
        self.queue(id, packet(if sub { 144 } else { 176 }, &bytes));
        Ok(())
    }
}
