#![forbid(unsafe_code)]
mod bench;
mod monitor;
use clap::{Parser, Subcommand};
use std::{
    env, fs,
    io::{self, Read, Write},
    path::PathBuf,
    time::Duration,
};
use wave::{Client, Config, UdpClient};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
#[derive(Parser)]
#[command(
    version,
    subcommand_precedence_over_arg = true,
    about = "PSRT client. Prefer WAVE_PASSWORD / WAVE_KEY (hex).",
    after_help = "Legacy: wave HOST:PORT -t FILTER[,FILTER] [--top | -m TEXT]\n        wave HOST:PORT --benchmark [--benchmark-workers 4]"
)]
struct Args {
    #[arg(value_name = "HOST:PORT", conflicts_with = "addr")]
    host: Option<String>,
    #[arg(short, long, global = true)]
    addr: Option<String>,
    #[arg(short, long, global = true, default_value = "")]
    user: String,
    /// Legacy password (visible in process list); prefer WAVE_PASSWORD
    #[arg(short, long, global = true)]
    password: Option<String>,
    /// Enable TLS, optionally specify server name
    #[arg(long,global=true,num_args=0..=1,default_missing_value="")]
    tls: Option<String>,
    #[arg(long, global = true, visible_alias = "tls-ca")]
    ca: Option<PathBuf>,
    /// Socket timeout, seconds
    #[arg(long, global = true, default_value = "5")]
    timeout: f64,
    #[arg(short, long, global = true)]
    topic: Option<String>,
    #[arg(short,long,conflicts_with_all=["top","benchmark"])]
    message: Option<String>,
    #[arg(long, conflicts_with = "benchmark")]
    top: bool,
    #[arg(long)]
    benchmark: bool,
    #[arg(long,global=true,visible_alias="iterations",default_value="10000",value_parser=clap::value_parser!(u32).range(1..))]
    benchmark_iterations: u32,
    #[arg(long,global=true,visible_alias="workers",default_value="4",value_parser=clap::value_parser!(u32).range(1..=256))]
    benchmark_workers: u32,
    #[arg(long, global = true, visible_alias = "cluster-sub")]
    benchmark_cluster_sub: Option<String>,
    #[command(subcommand)]
    cmd: Option<Command>,
}
#[derive(Subcommand)]
enum Command {
    Ping,
    /// Publish text or binary stdin
    Pub {
        topic: String,
        data: Option<String>,
    },
    /// Subscribe to comma-separated filters
    Sub {
        filter: String,
        #[arg(long)]
        once: bool,
    },
    Udp {
        topic: String,
        data: Option<String>,
        #[arg(long)]
        ack: bool,
    },
    /// Live per-topic totals (s: sort, q: quit)
    Top {
        filter: Option<String>,
        #[arg(long)]
        once: bool,
    },
    /// Measure subscriptions, publish and verified delivery
    #[command(visible_alias = "bench")]
    Benchmark,
}
fn payload(data: Option<String>) -> Result<Vec<u8>> {
    if let Some(s) = data {
        if let Some(size) = s.strip_prefix("==") {
            let len = usize::try_from(byte_unit::Byte::from_str(size)?.get_bytes())?;
            if len > 268_435_455 {
                return Err("generated payload exceeds 256 MiB limit".into());
            }
            return Ok((0..=255u8).cycle().take(len).collect());
        }
        return Ok(s.into_bytes());
    }
    let mut b = vec![];
    io::stdin().read_to_end(&mut b)?;
    Ok(b)
}
impl Args {
    fn config(&self, peer: Option<&str>) -> Result<Config> {
        let addr = peer
            .or(self.addr.as_deref())
            .or(self.host.as_deref())
            .unwrap_or("127.0.0.1:2873");
        let mut cfg = Config::new(addr)
            .auth(
                &self.user,
                self.password
                    .clone()
                    .or_else(|| env::var("WAVE_PASSWORD").ok())
                    .unwrap_or_default(),
            )
            .timeout(self.duration()?);
        if self.tls.is_some() || self.ca.is_some() {
            let auto = addr
                .rsplit_once(':')
                .ok_or("expected HOST:PORT")?
                .0
                .trim_matches(['[', ']']);
            let name = self
                .tls
                .as_deref()
                .filter(|n| !n.is_empty() && peer.is_none())
                .unwrap_or(auto);
            cfg = cfg.tls(name, self.ca.as_ref().map(fs::read).transpose()?);
        }
        Ok(cfg)
    }
    fn duration(&self) -> Result<Duration> {
        let t = Duration::try_from_secs_f64(self.timeout)?;
        if t.is_zero() {
            return Err("positive timeout required".into());
        }
        Ok(t)
    }
    fn command(&mut self) -> Result<Command> {
        if let Some(cmd) = self.cmd.take() {
            if self.top || self.benchmark || self.message.is_some() {
                return Err("select one operation".into());
            }
            return Ok(cmd);
        }
        if self.benchmark {
            return Ok(Command::Benchmark);
        }
        if self.top {
            return Ok(Command::Top {
                filter: None,
                once: false,
            });
        }
        let topic = self
            .topic
            .take()
            .ok_or("specify a command or -t TOPIC; see --help")?;
        Ok(if self.message.is_some() {
            Command::Pub {
                topic,
                data: self.message.take(),
            }
        } else {
            Command::Sub {
                filter: topic,
                once: false,
            }
        })
    }
}
fn udp_send(cfg: &Config, topic: &str, data: Option<String>, ack: bool) -> Result<()> {
    let mut udp = UdpClient::connect(cfg)?;
    if let Some(key) = env::var_os("WAVE_KEY") {
        let hex = key.to_str().ok_or("invalid hex")?;
        if !hex.is_ascii() || !matches!(hex.len(), 32 | 64) {
            return Err("invalid hex key".into());
        }
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        udp = udp.encrypted(&bytes)?;
    }
    udp.publish(topic, &payload(data)?, ack)?;
    Ok(())
}
fn listen(c: &mut Client, filter: &str, once: bool, legacy: bool) -> Result<()> {
    c.subscribe_bulk(&filter.split(',').collect::<Vec<_>>())?;
    loop {
        let msg = c.recv()?;
        let mut out = io::stdout().lock();
        if once {
            out.write_all(&msg.payload)?;
            break;
        }
        if legacy {
            let text = std::str::from_utf8(&msg.payload)
                .map_or_else(|_| format!("{:x?}", msg.payload), str::to_owned);
            writeln!(out, "{}\n---\n\"{text}\"", msg.topic)?;
        } else {
            write!(out, "{} ", msg.topic)?;
            out.write_all(&msg.payload)?;
            writeln!(out)?;
        }
        out.flush()?;
    }
    Ok(())
}
fn main() -> Result<()> {
    let mut args = Args::parse();
    let legacy = args.cmd.is_none();
    let cmd = args.command()?;
    let cfg = args.config(None)?;
    match cmd {
        Command::Benchmark => return bench::run(&args, &cfg),
        Command::Top { filter, once } => {
            return monitor::run(&cfg, filter.or(args.topic).as_deref().unwrap_or("#"), once);
        }
        Command::Udp { topic, data, ack } => return udp_send(&cfg, &topic, data, ack),
        _ => (),
    }
    let mut c = Client::connect(&cfg)?;
    match cmd {
        Command::Ping => {
            c.ping()?;
            println!("pong");
        }
        Command::Pub { topic, data } => c.publish(&topic, &payload(data)?)?,
        Command::Sub { filter, once } => listen(&mut c, &filter, once, legacy)?,
        _ => unreachable!(),
    }
    c.bye()?;
    Ok(())
}
