# velor-wave · PSRT only

Package velor-wave, library wave. Sync TCP and UDP are always available.
Without default features there are no external dependencies. Defaults:
tls (rustls, public roots or explicit CA) and crypto (UDP AES-GCM 128/256).
Opt into tokio for wave::async_client and cli for the wave executable
(includes tls and crypto). Enabling a feature does not select a transport:
use Config::tls to require TLS or UdpClient::encrypted to require AES.
Never send plaintext passwords over untrusted networks.

```rust
use wave::{Config, Client};
fn main() -> std::io::Result<()> {
    let mut c = Client::connect(&Config::new("127.0.0.1:2873"))?;
    c.subscribe("demo/+")?;
    c.publish("demo/temp", b"21.5")?;
    assert_eq!(c.recv()?.payload, b"21.5");
    c.bye()
}
```

With a Tokio runtime, await connect, subscribe, publish, recv and bye on
wave::async_client::Client. Both clients use a control/data pair. recv handles
heartbeats while waiting. No autonomous keepalive or reconnect task: ping
when idle outside recv. Reconnect after cancellation or transport errors.
UDP confirmation is per datagram; use one outstanding operation per socket.
No MQTT or Enterprise dependencies.

```sh
cargo build --release --locked --features cli
target/release/wave sub 'demo/#'
target/release/wave pub demo/temp 21.5
target/release/wave udp demo/temp 21.5 --ack
target/release/wave --addr localhost:2873 --user u --tls localhost --ca ca.pem ping
```

Use WAVE_PASSWORD for password auth or WAVE_KEY (32 or 64 hex digits)
for UDP AES. Omit data to read stdin; sub --once emits raw payload.

### Monitoring and benchmarking
```sh
wave top '#'                 # s: count/bytes; q: quit
wave top '#' --once          # snapshot after first delivery
wave pub demo/test ==1KiB
wave bench -t demo/bench --workers 2 --iterations 100
wave localhost:2873 --top -t 'demo/#'
wave localhost:2873 -t demo/a,demo/b
wave localhost:2873 -t demo/a -m hello
wave localhost:2873 --benchmark -t demo/bench --benchmark-iterations 100
```

top counts only messages this subscriber sees, not historical broker metrics.
Default benchmark: 4 workers, 10000 iterations, topic root benchmark.
Use an isolated broker: subscribers matching the prefix receive test traffic.
Allow at least 1 MB plus topic framing. pub-read uses separate receivers;
--cluster-sub HOST:PORT moves them to another PSRT node. Compare throughput,
not end-to-end latency. Legacy -p exposes credentials in argv; use WAVE_PASSWORD.
Use --tls --tls-ca FILE after HOST:PORT for certificate verification.
