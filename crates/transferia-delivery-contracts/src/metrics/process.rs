//! Blocking Linux procfs sampling. Call from a blocking collector, not an async task.
//! The caller supplies the actual OS clock frequency; no host capacity is inferred.

use std::num::NonZeroU64;
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ProcessSnapshot {
    pub cpu_percent: f64,
    pub rss_bytes: u64,
}

#[derive(Debug)]
pub enum ProcessSampleError {
    Io(std::io::Error),
    InvalidData,
}

impl std::fmt::Display for ProcessSampleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(_) => f.write_str("process statistics could not be read"),
            Self::InvalidData => f.write_str("process statistics are invalid"),
        }
    }
}
impl std::error::Error for ProcessSampleError {}

pub struct ProcessSampler {
    clock_ticks_per_second: NonZeroU64,
    previous: Option<(u64, Instant)>,
}

impl ProcessSampler {
    #[must_use]
    pub const fn new(clock_ticks_per_second: NonZeroU64) -> Self {
        Self {
            clock_ticks_per_second,
            previous: None,
        }
    }

    /// First CPU sample is the process lifetime average; subsequent samples use
    /// monotonic elapsed time. 100 percent is one core. RSS is bytes.
    /// Unsupported platforms return None; missing or malformed Linux data errors.
    pub fn sample(&mut self) -> Result<Option<ProcessSnapshot>, ProcessSampleError> {
        if !cfg!(target_os = "linux") {
            return Ok(None);
        }
        let stat = std::fs::read_to_string("/proc/self/stat").map_err(ProcessSampleError::Io)?;
        let status =
            std::fs::read_to_string("/proc/self/status").map_err(ProcessSampleError::Io)?;
        let uptime = std::fs::read_to_string("/proc/uptime").map_err(ProcessSampleError::Io)?;
        self.sample_text(&stat, &status, &uptime, Instant::now())
            .map(Some)
    }

    fn sample_text(
        &mut self,
        stat: &str,
        status: &str,
        uptime: &str,
        now: Instant,
    ) -> Result<ProcessSnapshot, ProcessSampleError> {
        let invalid = || ProcessSampleError::InvalidData;
        let (_, fields) = stat.rsplit_once(')').ok_or_else(invalid)?;
        let fields = fields.split_whitespace().collect::<Vec<_>>();
        let number = |index: usize| {
            fields
                .get(index)
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or_else(invalid)
        };
        let ticks = number(11)?.checked_add(number(12)?).ok_or_else(invalid)?;
        let frequency = self.clock_ticks_per_second.get() as f64;
        let (cpu_seconds, wall_seconds) =
            if let Some((previous_ticks, previous_time)) = self.previous {
                (
                    ticks.checked_sub(previous_ticks).ok_or_else(invalid)? as f64 / frequency,
                    now.checked_duration_since(previous_time)
                        .ok_or_else(invalid)?
                        .as_secs_f64(),
                )
            } else {
                let uptime = uptime
                    .split_whitespace()
                    .next()
                    .and_then(|value| value.parse::<f64>().ok())
                    .ok_or_else(invalid)?;
                (
                    ticks as f64 / frequency,
                    uptime - number(19)? as f64 / frequency,
                )
            };
        if !wall_seconds.is_finite() || wall_seconds <= 0.0 {
            return Err(invalid());
        }
        let rss_kib = status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .and_then(|line| {
                let mut fields = line.split_whitespace();
                let value = fields.next()?.parse::<u64>().ok()?;
                (fields.next()? == "kB").then_some(value)
            })
            .ok_or_else(invalid)?;
        let rss_bytes = rss_kib.checked_mul(1024).ok_or_else(invalid)?;
        self.previous = Some((ticks, now));
        Ok(ProcessSnapshot {
            cpu_percent: cpu_seconds * 100.0 / wall_seconds,
            rss_bytes,
        })
    }
}

#[cfg(test)]
#[path = "tests/process.rs"]
mod tests;
