use super::*;
use std::time::Duration;

fn stat(cpu: u64) -> String {
    let mut fields = vec!["0".to_owned(); 20];
    fields[0] = "R".to_owned();
    fields[11] = cpu.to_string();
    fields[19] = "1000".to_owned();
    format!("123 (command with ) spaces) {}", fields.join(" "))
}

#[test]
fn first_sample_uses_lifetime_then_monotonic_deltas_and_rss_bytes() {
    let mut sampler = ProcessSampler::new(NonZeroU64::new(100).unwrap());
    let now = Instant::now();
    let first = sampler
        .sample_text(&stat(500), "VmRSS: 42 kB\n", "20 0", now)
        .unwrap();
    assert_eq!(
        first,
        ProcessSnapshot {
            cpu_percent: 50.0,
            rss_bytes: 42 * 1024
        }
    );
    let second = sampler
        .sample_text(
            &stat(700),
            "VmRSS: 43 kB\n",
            "999 0",
            now + Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(second.cpu_percent, 200.0);
}

#[test]
fn missing_data_is_not_zero_utilization() {
    let mut sampler = ProcessSampler::new(NonZeroU64::new(100).unwrap());
    assert!(sampler
        .sample_text("invalid", "", "", Instant::now())
        .is_err());
    assert!(sampler
        .sample_text(&stat(0), "", "20", Instant::now())
        .is_err());
}
