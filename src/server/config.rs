use anyhow::{Context, Result, bail, ensure};
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use serde::Deserialize;
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};
#[derive(Deserialize)]
#[serde(untagged)]
pub enum List {
    One(String),
    Many(Vec<String>),
}
impl Default for List {
    fn default() -> Self {
        Self::Many(vec![])
    }
}
impl List {
    pub fn all(&self) -> &[String] {
        match self {
            Self::One(s) => std::slice::from_ref(s),
            Self::Many(v) => v,
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Server {
    pub workers: Option<usize>,
    pub data_queue: usize,
    pub max_topic_length: usize,
    pub max_topic_depth: usize,
    pub max_pub_size: usize,
    pub bind_stats: Option<String>,
    pub pid_file: Option<String>,
    pub license: Option<String>,
    pub latency_warn: Option<u64>,
    pub queue_bytes: Option<usize>,
    pub max_sessions: Option<usize>,
    pub max_subscriptions: Option<usize>,
    pub session_ttl: Option<u32>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proto {
    #[serde(default)]
    pub bind: List,
    #[serde(default)]
    pub bind_udp: List,
    pub udp_frame_size: Option<u16>,
    pub timeout: Option<f64>,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub tls_pkcs12: Option<String>,
    #[serde(default)]
    pub fips: bool,
    #[serde(default)]
    pub allow_no_tls: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mqtt {
    #[serde(default)]
    pub bind: List,
    #[serde(default)]
    pub bind_tls: List,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Auth {
    #[serde(default)]
    pub allow_anonymous: bool,
    pub acl: Option<String>,
    pub password_file: Option<String>,
    pub key_file: Option<String>,
}
#[derive(Deserialize)]
pub struct Cluster {
    pub config: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub server: Server,
    pub rt: Option<crate::server::rt::Rt>,
    pub proto: Proto,
    pub auth: Auth,
    pub mqtt: Option<Mqtt>,
    pub cluster: Option<Cluster>,
    #[serde(skip)]
    pub dir: PathBuf,
}
impl Config {
    pub fn load(path: Option<PathBuf>) -> Result<Self> {
        let file = if let Some(p) = path {
            p
        } else {
            let mut found = None;
            for ext in ["toml", "yaml", "yml"] {
                let p = PathBuf::from(format!("/etc/velor/wave/config.{ext}"));
                match fs::symlink_metadata(&p) {
                    Ok(_) => {
                        found = Some(p);
                        break;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                    Err(e) => return Err(e.into()),
                }
            }
            found.context("no Wave config in /etc/velor/wave")?
        };
        let file = std::path::absolute(file)?;
        log::info!("config {}", file.display());
        let raw = fs::read_to_string(&file)?;
        let mut c: Config = match file.extension().and_then(|e| e.to_str()) {
            Some("toml") => {
                toml::from_str(&raw).map_err(|_| anyhow::anyhow!("invalid TOML configuration"))?
            }
            Some("yml" | "yaml") => yaml(&file)?,
            _ => bail!("expected TOML or YAML"),
        };
        c.dir = file.parent().context("missing config directory")?.into();
        c.validated()
    }
    pub(super) fn validated(self) -> Result<Self> {
        let c = self;
        let s = &c.server;
        ensure!(
            (1..=256).contains(&s.workers.unwrap_or(1))
                && s.data_queue > 0
                && (1..=256).contains(&s.max_topic_depth)
                && s.max_pub_size > 0
                && s.max_topic_length > 0
                && s.max_pub_size.max(s.max_topic_length) <= 268_435_455,
            "invalid server limits"
        );
        ensure!(
            (0.001..=86400.).contains(&c.proto.timeout.unwrap_or(10.)),
            "invalid timeout"
        );
        ensure!(
            !c.proto.fips || cfg!(feature = "fips"),
            "requires FIPS build"
        );
        Ok(c)
    }
    pub fn tls(&self) -> Result<Option<Arc<ServerConfig>>> {
        let p = &self.proto;
        ensure!(
            p.tls_pkcs12.is_none(),
            "PKCS12 unsupported; supply PEM certificate and key"
        );
        if p.tls_cert.is_none() && p.tls_key.is_none() {
            ensure!(
                p.allow_no_tls
                    && self
                        .mqtt
                        .as_ref()
                        .is_none_or(|m| m.bind_tls.all().is_empty()),
                "TLS requires certificate + key"
            );
            return Ok(None);
        }
        let cert = CertificateDer::pem_file_iter(
            self.dir
                .join(p.tls_cert.as_ref().context("missing tls_cert")?),
        )?
        .collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_file(
            self.dir
                .join(p.tls_key.as_ref().context("missing tls_key")?),
        )?;
        let s = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(cert, key)?;
        ensure!(
            !cfg!(feature = "fips") || s.fips(),
            "FIPS configuration required"
        );
        Ok(Some(Arc::new(s)))
    }
}
pub fn yaml<T: serde::de::DeserializeOwned>(p: &Path) -> Result<T> {
    serde_yaml2::from_str(&fs::read_to_string(p)?)
        .map_err(|_| anyhow::anyhow!("invalid YAML in {}", p.display()))
}
#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Rule {
    #[serde(rename = "pub")]
    write: Vec<String>,
    sub: Vec<String>,
    admin: bool,
    pub replicator: bool,
}
pub struct Access {
    pub rules: HashMap<String, Rule>,
    pw: HashMap<String, String>,
    pub keys: HashMap<String, Vec<u8>>,
    anon: bool,
}
fn read_acl(cfg: &Config) -> Result<HashMap<String, Rule>> {
    let file = if let Some(path) = &cfg.auth.acl {
        cfg.dir.join(path)
    } else {
        let mut selected = None;
        for ext in ["toml", "yaml", "yml"] {
            let path = cfg.dir.join(format!("acl.{ext}"));
            match fs::symlink_metadata(&path) {
                Ok(_) => {
                    selected = Some(path);
                    break;
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
                Err(err) => return Err(err.into()),
            }
        }
        selected.context("no acl.toml, acl.yaml or acl.yml in config directory")?
    };
    let rules = if file.extension().is_some_and(|ext| ext == "toml") {
        toml::from_str(&fs::read_to_string(&file)?)
            .map_err(|_| anyhow::anyhow!("invalid ACL TOML in {}", file.display()))?
    } else {
        yaml(&file)?
    };
    log::info!("ACL {}", file.display());
    Ok(rules)
}
impl Access {
    pub fn read(c: &Config) -> Result<Self> {
        let a = &c.auth;
        let mut rules: HashMap<String, Rule> = read_acl(c)?;
        for r in rules.values_mut() {
            for s in r.sub.iter_mut().chain(&mut r.write) {
                *s = crate::server::tree::normalize(s, true)?;
            }
        }
        let mut pw = HashMap::new();
        if let Some(f) = &a.password_file {
            for l in fs::read_to_string(c.dir.join(f))?
                .lines()
                .filter(|l| !l.is_empty())
            {
                let (k, v) = l.split_once(':').context("invalid htpasswd")?;
                let _: bcrypt::HashParts = v
                    .parse()
                    .map_err(|_| anyhow::anyhow!("expected bcrypt htpasswd"))?;
                pw.insert(k.into(), v.into());
            }
        }
        let mut keys = HashMap::new();
        if let Some(f) = &a.key_file {
            for (k, v) in yaml::<HashMap<String, String>>(&c.dir.join(f))? {
                let key = hex::decode(v)?;
                ensure!(key.len() == 32, "expected 32-byte UDP key");
                keys.insert(k, key);
            }
        }
        Ok(Self {
            rules,
            pw,
            keys,
            anon: a.allow_anonymous && c.proto.allow_no_tls,
        })
    }
    pub fn login(&self, u: &str, p: &[u8]) -> Result<String> {
        let name = if u.is_empty() && p.is_empty() && self.anon {
            "_"
        } else {
            ensure!(
                !u.is_empty()
                    && self
                        .pw
                        .get(u)
                        .is_some_and(|h| bcrypt::verify(p, h).unwrap_or(false)),
                "access"
            );
            u
        };
        ensure!(self.rules.contains_key(name), "access");
        Ok(name.to_owned())
    }
    pub fn allow(&self, u: &str, t: &str, write: bool) -> bool {
        self.rules.get(u).is_some_and(|r| {
            r.admin
                || (if write { &r.write } else { &r.sub })
                    .iter()
                    .any(|f| crate::server::tree::covers(f, t))
        })
    }
}
