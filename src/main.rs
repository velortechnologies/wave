fn main() -> anyhow::Result<()> {
    anyhow::ensure!(!cfg!(feature = "fips"), "Free must not enable FIPS");
    wave::server::run(|cfg| {
        anyhow::ensure!(cfg.cluster.is_none(), "replication requires Enterprise");
        Ok(None)
    })
}
