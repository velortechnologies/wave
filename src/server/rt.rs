use anyhow::{Context, Result, ensure};
use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};
use thread_priority::{
    RealtimeThreadSchedulePolicy, ThreadPriority, ThreadSchedulePolicy,
    set_thread_priority_and_policy, thread_native_id, thread_schedule_policy_param,
};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rt {
    cpus: Option<String>,
    priority: Option<u8>,
}
fn cpu(text: &str) -> Result<usize> {
    let text = text.trim();
    ensure!(text.bytes().all(|v| v.is_ascii_digit()), "invalid CPU ID");
    let index = text.parse::<usize>().context("invalid CPU ID")?;
    ensure!(index < CpuSet::MAX_CPU, "CPU ID out of range");
    Ok(index)
}
fn mask(text: &str) -> Result<CpuSet> {
    let mut cpus = CpuSet::new();
    for part in text.split(',') {
        let (low, high) = part.split_once('-').unwrap_or((part, part));
        let (first, last) = (cpu(low)?, cpu(high)?);
        ensure!(first <= last, "reversed CPU range");
        for index in first..=last {
            cpus.set(index);
        }
    }
    Ok(cpus)
}
impl Rt {
    pub(crate) fn configure(&self, check: bool) -> Result<()> {
        let target = self
            .cpus
            .as_deref()
            .map(mask)
            .transpose()
            .context("rt.cpus")?;
        ensure!(
            self.priority.is_none_or(|v| (1..=99).contains(&v)),
            "rt.priority must be 1..99"
        );
        if check {
            return Ok(());
        }
        if let Some(cpus) = target {
            sched_setaffinity(None, &cpus).context("cannot apply rt.cpus")?;
            ensure!(
                sched_getaffinity(None)? == cpus,
                "rt.cpus restricted by cpuset or offline CPU"
            );
        }
        if let Some(priority) = self.priority {
            let policy = ThreadSchedulePolicy::Realtime(RealtimeThreadSchedulePolicy::Fifo);
            let tid = thread_native_id();
            set_thread_priority_and_policy(
                tid,
                ThreadPriority::Crossplatform(priority.try_into().map_err(anyhow::Error::msg)?),
                policy,
            )
            .context("cannot apply SCHED_FIFO: check LimitRTPRIO")?;
            let (actual, param) = thread_schedule_policy_param(tid)?;
            ensure!(
                actual == policy && param.sched_priority == i32::from(priority),
                "unexpected scheduler settings"
            );
        }
        log::info!("rt cpus={:?} fifo={:?}", self.cpus, self.priority);
        Ok(())
    }
}
#[test]
fn ranges() {
    let set = mask("1,3-5, 5").unwrap();
    assert_eq!(set.count(), 4);
    assert!(set.is_set(1) && set.is_set(4) && !set.is_set(2));
    for bad in ["", "2-1", "1,", "-1", "1-2-3", "999999", "x"] {
        assert!(mask(bad).is_err());
    }
}
