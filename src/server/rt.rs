use anyhow::{Context, Result, ensure};
use rtsc::thread_rt::{self, Params, Scheduling};

// Linux cpu_set_t on supported Wave targets.
const CPU_COUNT: usize = 1024;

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
    ensure!(index < CPU_COUNT, "CPU ID out of range");
    Ok(index)
}
fn mask(text: &str) -> Result<Vec<usize>> {
    let mut cpus = [false; CPU_COUNT];
    for part in text.split(',') {
        let (low, high) = part.split_once('-').unwrap_or((part, part));
        let (first, last) = (cpu(low)?, cpu(high)?);
        ensure!(first <= last, "reversed CPU range");
        cpus[first..=last].fill(true);
    }
    Ok(cpus
        .into_iter()
        .enumerate()
        .filter_map(|(i, set)| set.then_some(i))
        .collect())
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
            thread_rt::apply_for_current(&Params::new().with_cpu_ids(&cpus))
                .context("cannot apply rt.cpus")?;
            ensure!(
                thread_rt::get_for_current()
                    .context("cannot verify rt.cpus")?
                    .cpu_ids()
                    == cpus,
                "rt.cpus restricted by cpuset or offline CPU"
            );
        }
        if let Some(priority) = self.priority {
            let priority = Some(i32::from(priority));
            let params = Params::new()
                .with_scheduling(Scheduling::FIFO)
                .with_priority(priority);
            thread_rt::apply_for_current(&params)
                .context("cannot apply SCHED_FIFO: check LimitRTPRIO")?;
            let actual = thread_rt::get_for_current().context("cannot verify SCHED_FIFO")?;
            ensure!(
                actual.scheduling() == Scheduling::FIFO && actual.priority() == priority,
                "unexpected scheduler settings"
            );
        }
        log::info!("rt cpus={:?} fifo={:?}", self.cpus, self.priority);
        Ok(())
    }
}
#[test]
fn ranges() {
    assert_eq!(mask("5, 1,3-5, 5").unwrap(), [1, 3, 4, 5]);
    assert_eq!(mask("1023").unwrap(), [1023]);
    for bad in ["", "2-1", "1,", "-1", "1-2-3", "1024", "0-999999", "x"] {
        assert!(mask(bad).is_err());
    }
}

#[test]
fn check_only_validates() {
    let rt = Rt {
        cpus: Some("0-2".into()),
        priority: Some(99),
    };
    rt.configure(true).unwrap();
    for priority in [0, 100] {
        assert!(
            Rt {
                cpus: None,
                priority: Some(priority)
            }
            .configure(true)
            .is_err()
        );
    }
}
