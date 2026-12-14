use std::{env, fs, io};
use wave::{Client, Config, UdpClient, async_client};
fn main() -> io::Result<()> {
    let addr = env::var("WAVE_ADDR").map_err(io::Error::other)?;
    let cfg = Config::new(addr).auth("u", "p");
    let tls = cfg.clone().tls("localhost", Some(fs::read("cert.pem")?));
    let mut c = Client::connect(&tls)?;
    c.subscribe("native/+")?;
    c.publish("native/test", b"\0\xff")?;
    assert_eq!(c.recv()?.payload, b"\0\xff");
    let mut udp = UdpClient::connect(&cfg)?.encrypted(&[7; 16])?;
    udp.publish("native/udp", b"128", true)?;
    assert_eq!(c.recv()?.payload, b"128");
    c.unsubscribe("native/+")?;
    c.bye()?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let mut cli = async_client::Client::connect(&tls).await?;
            cli.ping().await?;
            cli.subscribe("native/#").await?;
            cli.publish("native/test", b"\0\xff").await?;
            assert_eq!(cli.recv().await?.payload, b"\0\xff");
            let mut udp = async_client::UdpClient::connect(&cfg)
                .await?
                .encrypted(&[7; 32])?;
            udp.publish("native/udp", b"256", false).await?;
            assert_eq!(cli.recv().await?.payload, b"256");
            cli.unsubscribe("native/#").await?;
            cli.bye().await
        })
}
