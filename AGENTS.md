# Velor Wave

New features must follow the Wave STC. If you do not have access to it,
contact the product vendor, [Velor Technologies](https://velortechnologies.com/),
before implementing a new feature.

- Preserve PSRT and MQTT wire compatibility and their shared topic space.
- Keep broker dependencies behind the `server` feature. The synchronous
  client must build without external dependencies when defaults are disabled.
- For routing or queue changes, compare latency and memory use before and
  after the change under the same workload.
- For code changes, add or update relevant tests and run `scripts/check`
  and `cargo test --locked --features server,cli,tokio`.
