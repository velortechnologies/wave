# Wave Enterprise demo

These three demo licenses have no time limit. Each is valid only on the
matching Linux hostname: `node1`, `node2` or `node3`.

Use the Wave Enterprise binary. For VMs, check the hostname **inside** the VM
or container running the broker. Copy the matching file next to your
configuration and set `server.license` in the existing server section. For
example, on `node1`:

```toml
[server]
license = "node1.key"
```

For YAML, set `license: node1.key` under `server:`. Repeat with the matching
key on each node. Replication also requires TLS and a configured peer list.
These files are not TLS keys and do not enable replication in the Free binary.
