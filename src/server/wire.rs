use crate::server::{config::Access, tree::normalize};
use anyhow::{Context, Result, bail, ensure};
use std::sync::Arc;
use std::time::{Duration, Instant};
pub struct Read<'a>(pub &'a [u8]);
impl<'a> Read<'a> {
    pub fn bytes(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(n <= self.0.len(), "short");
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.bytes(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.bytes(2)?.try_into()?))
    }
    pub fn id(&mut self) -> Result<u16> {
        let id = self.u16()?;
        ensure!(id != 0, "zero identifier");
        Ok(id)
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.bytes(4)?.try_into()?))
    }
    pub fn blob(&mut self) -> Result<&'a [u8]> {
        let n = self.u16()?;
        self.bytes(n as usize)
    }
    pub fn str(&mut self) -> Result<&'a str> {
        let t = std::str::from_utf8(self.blob()?)?;
        ensure!(!t.contains('\0'), "null");
        Ok(t)
    }
    pub fn props(&mut self, level: u8, allowed: &[u8]) -> Result<Props> {
        let mut props = Props::default();
        if level != 5 {
            return Ok(props);
        }
        let (n, width) = var(self.0)?.context("missing property length")?;
        self.bytes(width)?;
        let mut reader = Read(self.bytes(n)?);
        let mut seen = 0u64;
        while !reader.0.is_empty() {
            let tag = reader.u8()?;
            ensure!(allowed.contains(&tag), "unexpected property");
            let mask = 1u64 << tag;
            ensure!(tag == 38 || seen & mask == 0, "duplicate");
            seen |= mask;
            let start = reader.0;
            match tag {
                1 | 23 | 25 => ensure!(reader.u8()? <= 1, "flag"),
                2 => props.exp = Some(reader.u32()?),
                3 | 31 => {
                    reader.str()?;
                }
                8 => {
                    normalize(reader.str()?, false)?;
                }
                9 => {
                    reader.blob()?;
                }
                11 => {
                    let (value, width) = var(reader.0)?.context("subscription id")?;
                    ensure!(value > 0, "sub id");
                    reader.bytes(width)?;
                    props.sub = Some(value);
                }
                17 => props.session = Some(reader.u32()?),

                24 => props.delay = reader.u32()?,

                33 => props.receive = Some(reader.id()?),
                34 => {
                    reader.u16()?;
                }
                35 => props.alias = Some(reader.id()?),
                38 => {
                    reader.str()?;
                    reader.str()?;
                }
                39 => {
                    let value = reader.u32()?;
                    ensure!(value > 0, "packet limit");
                    props.limit = Some(value as usize);
                }
                _ => bail!("property"),
            }
            if matches!(tag, 1 | 3 | 8 | 9 | 38) {
                props.forward.push(tag);
                props.forward.extend(&start[..start.len() - reader.0.len()]);
            }
        }
        Ok(props)
    }
}
#[derive(Default)]
pub struct Props {
    pub session: Option<u32>,
    pub exp: Option<u32>,
    pub delay: u32,
    pub alias: Option<u16>,
    pub limit: Option<usize>,
    pub receive: Option<u16>,
    pub sub: Option<usize>,
    pub forward: Vec<u8>,
}
pub fn var(b: &[u8]) -> Result<Option<(usize, usize)>> {
    let mut n = 0;
    for i in 0..4 {
        let Some(&a) = b.get(i) else { return Ok(None) };
        n |= ((a & 127) as usize) << (7 * i);
        if a < 128 {
            ensure!(i == 0 || a != 0, "nonminimal");
            return Ok(Some((n, i + 1)));
        }
    }
    bail!("variable length")
}
pub fn enc(out: &mut Vec<u8>, mut n: usize) {
    loop {
        let k = n.to_le_bytes()[0] & 0x7f;
        n /= 128;
        out.push(if n > 0 { k | 128 } else { k });
        if n == 0 {
            break;
        }
    }
}
pub fn packet(op: u8, b: &[u8]) -> Vec<u8> {
    let mut a = vec![op];
    enc(&mut a, b.len());
    a.extend(b);
    a
}
#[derive(Clone, Debug)]
pub struct Msg {
    pub name: String,
    pub data: Arc<[u8]>,
    pub qos: u8,
    pub expires: Option<Instant>,
    pub props: Vec<u8>,
}
impl Msg {
    pub fn new(name: String, data: &[u8], qos: u8, p: Props) -> Self {
        Self {
            name,
            data: data.into(),
            qos,
            expires: p
                .exp
                .map(|v| Instant::now() + Duration::from_secs(v.into())),
            props: p.forward,
        }
    }
    pub fn expired(&self) -> bool {
        self.expires.is_some_and(|t| t <= Instant::now())
    }
    pub fn psrt(&self) -> Vec<u8> {
        let mut b = vec![1, 127];
        b.extend(
            u32::try_from(self.name.len() + 1 + self.data.len())
                .unwrap_or_default()
                .to_le_bytes(),
        );
        b.extend(self.name.as_bytes());
        b.push(0);
        b.extend(&*self.data);
        b
    }
    pub fn mqtt(&self, level: u8, q: u8, id: u16, ids: &[usize]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend(
            u16::try_from(self.name.len())
                .unwrap_or_default()
                .to_be_bytes(),
        );
        b.extend(self.name.as_bytes());
        if q > 0 {
            b.extend(id.to_be_bytes());
        }
        if level == 5 {
            let mut p = self.props.clone();
            if let Some(t) = self.expires {
                p.push(2);
                p.extend(
                    {
                        let remaining = t.saturating_duration_since(Instant::now());
                        u32::try_from(
                            remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0),
                        )
                        .unwrap_or(u32::MAX)
                    }
                    .to_be_bytes(),
                );
            }
            for i in ids {
                p.push(11);
                enc(&mut p, *i);
            }
            enc(&mut b, p.len());
            b.extend(p);
        }
        b.extend(&*self.data);
        packet(0x30 | (q << 1), &b)
    }
}
pub fn split(b: &[u8]) -> Result<(&str, &[u8])> {
    let i = b.iter().position(|&x| x == 0).context("delimiter")?;
    Ok((std::str::from_utf8(&b[..i])?, &b[i + 1..]))
}
pub struct Login {
    pub name: String,
    pub user: String,
    pub lvl: u8,
    pub clean: bool,
    pub keep: u16,
    pub will: Option<Msg>,
    pub delay: u32,
    pub opts: Props,
    pub denied: u8,
}
pub fn connect(bytes: &[u8], acl: &Access, session: usize) -> Result<Login> {
    let mut reader = Read(bytes);
    let proto = reader.str()?;
    let lvl = reader.u8()?;
    ensure!(
        matches!((proto, lvl), ("MQIsdp", 3) | ("MQTT", 4 | 5)),
        "version"
    );
    let flags = reader.u8()?;
    let clean = flags & 2 != 0;
    ensure!(
        flags & 1 == 0 && (flags & 4 != 0 || flags & 0x38 == 0) && flags & 0x18 != 24,
        "flags"
    );
    let keep = reader.u16()?;
    let opts = reader.props(lvl, &[17, 33, 39, 34, 25, 23, 38])?;
    let mut name = reader.str()?.to_owned();
    if name.is_empty() {
        ensure!(clean && lvl != 3, "client id");
        name = format!("wave-{session:x}");
    }
    let mut delay = 0;
    let mut denied = 0;
    let will = if flags & 4 != 0 {
        let props = reader.props(lvl, &[24, 1, 2, 3, 8, 9, 38])?;
        delay = props.delay;
        if lvl == 5 && flags & 32 != 0 {
            denied = 154;
        }
        Some(Msg::new(
            normalize(reader.str()?, false)?,
            reader.blob()?,
            (flags >> 3) & 3,
            props,
        ))
    } else {
        None
    };
    let u = if flags & 128 != 0 { reader.str()? } else { "" };
    let pw = if flags & 64 != 0 { reader.blob()? } else { &[] };
    ensure!(reader.0.is_empty(), "connect tail");
    let user = acl.login(u, pw).unwrap_or_default();
    if user.is_empty()
        || will
            .as_ref()
            .is_some_and(|w| !acl.allow(&user, &w.name, true))
    {
        denied = if lvl == 5 { 135 } else { 5 }
    }
    Ok(Login {
        name,
        user,
        lvl,
        clean,
        keep,
        will,
        delay,
        opts,
        denied,
    })
}
pub fn udp(bytes: &[u8], acl: &Access, plain: bool) -> Result<(Msg, bool)> {
    use aws_lc_rs::aead::{AES_128_GCM, AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
    ensure!(
        bytes.starts_with(&[238, 170, 1, 0]) && bytes.len() > 5,
        "header"
    );
    let (user_name, body) = split(&bytes[5..])?;
    let mut tmp;
    let (user, plain_body) = match bytes[4] {
        0 if plain => {
            let (pw, plain_body) = split(body)?;
            (acl.login(user_name, pw.as_bytes())?, plain_body)
        }
        2 | 3 => {
            ensure!(body.len() >= 28, "GCM");
            let key = acl.keys.get(user_name).context("key")?;
            let alg = if bytes[4] == 2 {
                &AES_128_GCM
            } else {
                &AES_256_GCM
            };
            let cipher = LessSafeKey::new(
                UnboundKey::new(alg, &key[..alg.key_len()]).map_err(|_| anyhow::anyhow!("key"))?,
            );
            tmp = body[12..].to_vec();
            let out = cipher
                .open_in_place(
                    Nonce::assume_unique_for_key(body[..12].try_into()?),
                    Aad::empty(),
                    &mut tmp,
                )
                .map_err(|_| anyhow::anyhow!("tag"))?;
            (user_name.into(), &out[..])
        }
        _ => bail!("mode"),
    };
    ensure!(
        plain_body.len() > 2 && plain_body[1] == 127 && matches!(plain_body[0], 1 | 33),
        "op"
    );
    let (topic_name, d) = split(&plain_body[2..])?;
    let name = normalize(topic_name, false)?;
    ensure!(acl.allow(&user, &name, true), "access");
    Ok((Msg::new(name, d, 0, Props::default()), plain_body[0] == 1))
}
pub fn ps_len(
    b: &[u8],
    login: bool,
    repl: bool,
    limit: usize,
    topics: usize,
) -> Result<Option<usize>> {
    if b.is_empty() {
        return Ok(None);
    }
    let (h, max) = if login {
        (4, 65535)
    } else if repl {
        (13, limit)
    } else {
        match b[0] {
            0 | 255 => return Ok(Some(1)),
            1 => (6, limit),
            2 | 3 | 17 => (5, topics),
            _ => bail!("op"),
        }
    };
    if b.len() < h {
        return Ok(None);
    }
    let n = u32::from_le_bytes(b[h - 4..h].try_into()?) as usize;
    ensure!(n <= max, "frame limit");
    Ok((b.len() >= n + h).then_some(n + h))
}
#[test]
fn boundaries() {
    assert!(var(&[128; 4]).is_err());
    assert!(var(&[128]).unwrap().is_none());
    assert!(ps_len(&[1, 127, 255, 255, 255, 255], false, false, 10, 10).is_err());
}
