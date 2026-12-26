use super::{
    config::{Config, List},
    net::{self, Init},
};
use eva_sdk::prelude::*;
use serde::Deserialize;
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

struct Handlers(ServiceInfo);
#[async_trait]
impl RpcHandlers for Handlers {
    async fn handle_call(&self, event: RpcEvent) -> RpcResult {
        svc_handle_default_rpc(event.parse_method()?, &self.0)
    }
}

fn configure(mut cfg: Config, root: &Path, workers: usize, timeout: f64) -> anyhow::Result<Config> {
    root.clone_into(&mut cfg.dir);
    cfg.server.workers = Some(workers);
    cfg.proto.timeout.get_or_insert(timeout);
    cfg.server.pid_file = None;
    let adjust = |s: &mut String| {
        if !s.starts_with('/')
            && matches!(
                Path::new(s).extension().and_then(|v| v.to_str()),
                Some("sock" | "socket")
            )
        {
            let path = if s.starts_with('.') {
                std::path::absolute(&*s)?
            } else {
                root.join(&*s)
            };
            *s = path.to_string_lossy().into_owned();
        }
        Ok::<(), std::io::Error>(())
    };
    match &mut cfg.proto.bind {
        List::One(x) => adjust(x)?,
        List::Many(xs) => xs.iter_mut().try_for_each(adjust)?,
    }
    cfg.validated()
}

pub(super) fn launch(init: Init) -> anyhow::Result<()> {
    svc_launch(|initial| service(initial, init))?;
    Ok(())
}
async fn service(mut initial: Initial, init: Init) -> EResult<()> {
    let raw = initial
        .take_config()
        .ok_or_else(|| Error::invalid_data("missing broker configuration"))?;
    let cfg = configure(
        Config::deserialize(raw)?,
        Path::new(initial.eva_dir()),
        initial.workers() as usize,
        initial.timeout().as_secs_f64(),
    )
    .map_err(Error::invalid_data)?;
    let rpc = initial
        .init_rpc(Handlers(ServiceInfo::new(
            "Velor Technologies",
            env!("CARGO_PKG_VERSION"),
            "Velor Wave",
        )))
        .await?;
    let bound = net::prebind(&cfg).map_err(Error::failed)?;
    initial.drop_privileges()?;
    let client = rpc.client().clone();
    svc_init_logs(&initial, client.clone())?;
    svc_start_signal_handlers();
    let stop = Arc::new(AtomicBool::new(false));
    let flag = stop.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut broker =
        tokio::task::spawn_blocking(move || net::serve(init, cfg, false, flag, Some((bound, tx))));
    if rx.await.is_ok() {
        let ready = svc_mark_ready(&client).await;
        if ready.is_ok() {
            tokio::select! {
                ()=svc_block(&rpc)=>{},
                result=&mut broker=>{
                    svc_mark_terminating(&client).await?;
                    return result.map_err(Error::failed)?.map_err(Error::failed);
                }
            }
        }
        stop.store(true, Ordering::Relaxed);
        ready?;
        svc_mark_terminating(&client).await?;
    }
    broker.await.map_err(Error::failed)?.map_err(Error::failed)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn launcher_owns_process_settings() {
        let raw = serde_json::json!({
            "server":{"workers":99,"pid_file":"/tmp/ignored","data_queue":16,"max_topic_length":256,"max_topic_depth":32,"max_pub_size":1024},
            "proto":{"allow_no_tls":true,"bind":["127.0.0.1:2873","var/psrtd.sock","/run/fixed.sock"]},
            "auth":{"acl":"/etc/velor/wave/acl.yml"}
        });
        let config = || serde_json::from_value(raw.clone()).unwrap();
        let root = Path::new("/opt/eva4");
        let cfg = configure(config(), root, 4, 10.).unwrap();
        assert_eq!(cfg.server.workers, Some(4));
        assert_eq!(cfg.proto.timeout, Some(10.));
        assert!(cfg.server.pid_file.is_none());
        assert_eq!(
            cfg.proto.bind.all(),
            [
                "127.0.0.1:2873",
                "/opt/eva4/var/psrtd.sock",
                "/run/fixed.sock"
            ]
        );
        assert!(configure(config(), root, 0, 10.).is_err());
        assert!(configure(config(), root, 2, 0.).is_err());
    }
}
