# Velor Wave 0.1.0 · Linux engineering preview

One package, `velor-wave` (library `wave`), built with stable Rust, edition 2024.
Default: PSRT client with `tls` and `crypto`. No broker dependencies.
Use `--no-default-features` for a dependency-free synchronous client, or
add `tokio` for the async API. The Linux broker uses mio, not Tokio.

```sh
cargo build --locked --release --features cli          # wave
cargo build --locked --release --features server       # waved
cargo build --locked --release --features cli,server   # both
```

The `server` feature exposes `wave::server`. The private Enterprise binary
uses `server,fips` without default features; do not enable `fips` for Free.

Check without binding: `target/release/waved --check -C examples/config.toml`.
Remove --check to run. The example is anonymous, loopback-only, with subscriptions to `#` and publishing restricted to `demo/#`.
Dashboard: http://127.0.0.1:8880/ with /stats JSON. Keep it private.
No daemonization. Stop with SIGTERM. Default logging info; RUST_LOG changes
filter, nonempty INVOCATION_ID chooses systemd formatting.

Without -C, move the PSRT configuration directory to /etc/velor/wave;
the first existing config.toml, config.yaml or config.yml wins. No fallback
on invalid files. Paths to auth and certificate files are relative to the config.
Use proto.tls_cert and tls_key in PEM format. Do not enable allow_no_tls
in secure deployments. PSRT negotiates TLS on control and data connections.
MQTT listeners are opt-in: mqtt.bind_tls for TLS, mqtt.bind for plaintext.
auth.password_file uses bcrypt htpasswd, auth.key_file maps users to 32-byte
hex UDP keys in YAML. SIGHUP reloads authorizations and forces reauthentication;
restart for listener and certificate changes. Free rejects cluster configuration.

A single mio loop owns I/O, the subscription trie and RAM sessions. server.workers
sets the auth/UDP worker pool, not one thread per connection. Leading and
repeated slashes normalize before authorization. PSRT TCP/UDP and MQTT
3.1/3.1.1/5 share the topic space. No retained store: MQTT 3 retained publishes
are live only; MQTT 5 advertises retain unavailable. No WebSockets or mTLS.
Offline session state is bounded and lost on restart. Defaults: 86400 s session
cap, 16 MiB per queue, 65536 sessions and 65536 filters per session.
Not production-qualified: no full conformance or sustained load claim.
PKCS#12 not supported in this preview. No shared subscriptions.

## Native PSRT client and quality checks
See [CLIENT.md](CLIENT.md). Run scripts/check for Free and the client (or scripts/check
../wave-internal to include private targets). Requires cargo-audit, Clippy
and rustfmt. Audit denies warnings; scripts/clippy reproduces the owner
all + pedantic lint flags with warnings fatal. Do not ignore advisories.

### Optional Linux scheduling
With no [rt], inherit the launcher settings. Example:

    [rt]
    cpus = "4-7,10"
    priority = 10

Each field is optional. CPU IDs and inclusive ranges are comma-separated.
Priority selects SCHED_FIFO 1–99. Use a scoped systemd LimitRTPRIO equal
to the tested priority, not a root service. Validate CPU assignments first.
Settings are applied before peer and worker creation; all inherit the same
mask and policy. Failure or a partial affinity mask aborts startup. --check
only validates syntax and limits; SIGHUP does not change scheduling.

### ACL discovery
Explicit auth.acl wins (relative to config or absolute). Otherwise Wave
selects the first existing acl.toml, acl.yaml or acl.yml next to the config
at startup and on SIGHUP. Invalid files never cause fallback. Failed reload
keeps the previous permissions. See examples/acl.toml; quote dotted usernames.

### Dashboard history
GET /stats includes uptime in whole seconds from broker startup (monotonic).
GET /stats?history=1 also includes the last five minutes of cumulative samples
from broker RAM. Each row is [elapsed_ms, published, sent, pub_bytes,
sent_bytes, sub_ops, send_us]. Samples are collected about once per second
even when the dashboard is closed. The graphs show interval rates and mean
dispatch time, with current and peak values for the displayed window.
Restarting the broker resets uptime, counters and history.

### Prometheus
Scrape GET /metrics on server.bind_stats (same access as the dashboard,
no separate listener or authentication). The dashboard does not link to this
Prometheus 0.0.4 text endpoint. wave_clients has protocol="psrt" and
protocol="mqtt" series; remaining metrics are unlabeled broker aggregates.
Use rate(wave_published_messages_total[1m]) for inbound messages/s.
wave_dispatch_seconds_total measures accumulated dispatch work, not
network delay or acknowledgements. Counters reset on process restart.
Worker and peer channels use bounded RTSC queues; event-loop-local
buffers remain plain deques.
