use crate::{Args, Result};
use std::{
    io, thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use wave::{Client, Config};
struct Worker {
    prefix: String,
    client: Client,
    reader: Option<Client>,
}
fn stage(
    workers: &mut [Worker],
    label: &str,
    n: u32,
    work: impl Fn(&mut Worker) -> io::Result<()> + Sync,
) -> io::Result<()> {
    let start = Instant::now();
    thread::scope(|scope| {
        let jobs: Vec<_> = workers
            .iter_mut()
            .map(|worker| scope.spawn(|| work(worker)))
            .collect();
        for job in jobs {
            job.join()
                .map_err(|_| io::Error::other("benchmark worker stopped"))??;
        }
        Ok::<_, io::Error>(())
    })?;
    let elapsed = start.elapsed().as_secs_f64().max(f64::EPSILON);
    let count = n * u32::try_from(workers.len()).map_err(io::Error::other)?;
    println!(
        "{label:<20} {count:>10} {elapsed:>10.4} {:>14.1}",
        f64::from(count) / elapsed
    );
    Ok(())
}
fn transfer(
    worker: &mut Worker,
    topic: &str,
    data: &[u8],
    n: u32,

    limit: Duration,
) -> io::Result<()> {
    let reader = worker.reader.as_mut();
    thread::scope(|scope| {
        let job = reader.map(|rx| {
            scope.spawn(move || {
                for _ in 0..n {
                    let msg = rx.recv_timeout(limit)?;
                    if msg.topic != topic || msg.payload != data {
                        return Err(io::Error::other("benchmark delivery mismatch"));
                    }
                }
                Ok::<_, io::Error>(())
            })
        });
        for _ in 0..n {
            worker.client.publish(topic, data)?;
        }
        if let Some(j) = job {
            j.join()
                .map_err(|_| io::Error::other("receiver stopped"))??;
        }
        Ok::<_, io::Error>(())
    })
}
pub(super) fn run(args: &Args, cfg: &Config) -> Result<()> {
    let n = args.benchmark_iterations;
    let total = args
        .benchmark_workers
        .checked_mul(n)
        .ok_or("too many operations")?;
    let limit = args.duration()?;
    let receiver = args.config(args.benchmark_cluster_sub.as_deref())?;
    let run = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let root = args
        .topic
        .as_deref()
        .unwrap_or("benchmark")
        .trim_matches('/');
    if root.is_empty() || root.contains(['#', '+', '\0']) || root.contains("//") {
        return Err("invalid benchmark prefix".into());
    }
    let mut workers = Vec::new();
    for index in 0..args.benchmark_workers {
        workers.push(Worker {
            prefix: format!("{root}/{run}/{index}"),
            client: Client::connect(cfg)?,
            reader: None,
        });
    }
    println!("{} workers x {n} iterations = {total}", workers.len());
    println!(
        "{:<20} {:>10} {:>10} {:>14}",
        "stage", "operations", "seconds", "ops/s"
    );
    stage(&mut workers, "subscribe", n, |worker| {
        for i in 0..n {
            worker.client.subscribe(&format!("{}/{i}", worker.prefix))?;
        }
        Ok(())
    })?;
    for (label, size, div) in [
        ("10b", 10, 1),
        ("1kb", 1000, 1),
        ("10kb", 10_000, 1),
        ("100kb", 100_000, 10),
        ("1mb", 1_000_000, 100),
    ] {
        let data: Vec<u8> = (0..=255).cycle().take(size).collect();
        let iterations = (n / div).max(1);
        for read in [false, true] {
            let name = format!("pub-{}{label}", if read { "read-" } else { "" });
            if read {
                for worker in &mut workers {
                    let mut rx = Client::connect(&receiver)?;
                    rx.subscribe(&format!("{}/test/{name}", worker.prefix))?;
                    worker.reader = Some(rx);
                }
            }
            stage(&mut workers, &name, iterations, |worker| {
                let topic = format!("{}/test/{name}", worker.prefix);
                transfer(worker, &topic, &data, iterations, limit)
            })
            .map_err(|e| io::Error::other(format!("{name}: {e}")))?;
            for worker in &mut workers {
                if let Some(mut rx) = worker.reader.take() {
                    rx.unsubscribe(&format!("{}/test/{name}", worker.prefix))?;
                    rx.bye()?;
                }
            }
        }
    }
    stage(&mut workers, "unsubscribe", n, |worker| {
        for i in 0..n {
            worker
                .client
                .unsubscribe(&format!("{}/{i}", worker.prefix))?;
        }
        Ok(())
    })?;
    for worker in workers {
        worker.client.bye()?;
    }
    Ok(())
}
