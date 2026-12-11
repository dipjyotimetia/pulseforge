use crate::httpclient;
use crate::unixecho;
use hdrhistogram::Histogram;
use rand::{rngs::StdRng, RngExt, SeedableRng};
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone)]
pub struct Config {
    pub rate: f64,
    pub duration: Duration,
    pub workers: usize,
    pub max_inflight: usize,
    pub arrival: String,
    pub mode: String,
    pub url: String,
    pub socket: String,
    pub deadline: Duration,
}

#[derive(Serialize)]
pub struct Report {
    pub language: String,
    pub mode: String,
    pub arrival: String,
    pub target_rate_ops: f64,
    pub achieved_rate_ops: f64,
    pub workers: usize,
    pub max_inflight: usize,
    pub attempted: u64,
    pub completed: u64,
    pub dropped: u64,
    pub cancelled: u64,
    pub scheduler_lag_p50_ns: u64,
    pub scheduler_lag_p99_ns: u64,
    pub scheduler_lag_p999_ns: u64,
    pub arrival_latency_p50_ns: u64,
    pub arrival_latency_p99_ns: u64,
    pub arrival_latency_p999_ns: u64,
    pub memory_rss_bytes: u64,
    pub duration_ms: u64,
}

struct Job {
    scheduled: Instant,
}

pub fn run(cfg: Config) -> Report {
    let workers = cfg.workers.max(1);
    let max_inflight = cfg.max_inflight.max(1);

    let attempted = Arc::new(AtomicU64::new(0));
    let completed = Arc::new(AtomicU64::new(0));
    let dropped = Arc::new(AtomicU64::new(0));
    let cancelled = Arc::new(AtomicU64::new(0));
    let in_flight = Arc::new(AtomicU64::new(0));

    let lag_histograms: Vec<Arc<Mutex<Histogram<u64>>>> = (0..workers)
        .map(|_| Arc::new(Mutex::new(Histogram::new(3).unwrap())))
        .collect();
    let lat_histograms: Vec<Arc<Mutex<Histogram<u64>>>> = (0..workers)
        .map(|_| Arc::new(Mutex::new(Histogram::new(3).unwrap())))
        .collect();

    let (tx, rx) = flume::bounded::<Job>(max_inflight * 2);

    let mut handles = Vec::with_capacity(workers);
    for w in 0..workers {
        let rx = rx.clone();
        let cfg = cfg.clone();
        let completed = completed.clone();
        let cancelled = cancelled.clone();
        let in_flight = in_flight.clone();
        let lag_h = lag_histograms[w].clone();
        let lat_h = lat_histograms[w].clone();
        handles.push(thread::spawn(move || {
            while let Ok(job) = rx.recv() {
                let started = Instant::now();
                let lag_ns = started.duration_since(job.scheduled).as_nanos() as u64;
                lag_h.lock().unwrap().record(lag_ns).ok();

                let deadline = job.scheduled + cfg.deadline;
                let result = execute(&cfg, deadline);
                in_flight.fetch_sub(1, Ordering::Relaxed);

                match result {
                    Ok(()) => {
                        completed.fetch_add(1, Ordering::Relaxed);
                        let lat_ns = started.elapsed().as_nanos() as u64;
                        lat_h.lock().unwrap().record(lat_ns).ok();
                    }
                    Err(ExecuteError::Cancelled) => {
                        cancelled.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(ExecuteError::Failed) => {}
                }
            }
        }));
    }
    let start = Instant::now();
    let end = start + cfg.duration;
    let mut rng = StdRng::from_rng(&mut rand::rng());
    let mut next = start;

    while Instant::now() < end {
        if cfg.arrival == "poisson" {
            let u: f64 = rng.random::<f64>().max(1e-12);
            let interval = Duration::from_secs_f64(-u.ln() / cfg.rate.max(1.0));
            next += interval;
        } else {
            next += Duration::from_secs_f64(1.0 / cfg.rate.max(1.0));
        }
        if next > end {
            break;
        }
        if let Some(sleep) = next.checked_duration_since(Instant::now()) {
            thread::sleep(sleep);
        }

        attempted.fetch_add(1, Ordering::Relaxed);
        if in_flight.load(Ordering::Relaxed) >= max_inflight as u64 {
            dropped.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        in_flight.fetch_add(1, Ordering::Relaxed);
        if tx.send(Job { scheduled: next }).is_err() {
            in_flight.fetch_sub(1, Ordering::Relaxed);
        }
    }

    drop(tx);
    for h in handles {
        let _ = h.join();
    }

    let elapsed = start.elapsed();
    let achieved = completed.load(Ordering::Relaxed) as f64 / elapsed.as_secs_f64();

    let mut lag_merged = Histogram::<u64>::new(3).unwrap();
    let mut lat_merged = Histogram::<u64>::new(3).unwrap();
    for h in &lag_histograms {
        lag_merged += &*h.lock().unwrap();
    }
    for h in &lat_histograms {
        lat_merged += &*h.lock().unwrap();
    }

    Report {
        language: "rust".into(),
        mode: cfg.mode,
        arrival: cfg.arrival,
        target_rate_ops: cfg.rate,
        achieved_rate_ops: achieved,
        workers,
        max_inflight,
        attempted: attempted.load(Ordering::Relaxed),
        completed: completed.load(Ordering::Relaxed),
        dropped: dropped.load(Ordering::Relaxed),
        cancelled: cancelled.load(Ordering::Relaxed),
        scheduler_lag_p50_ns: lag_merged.value_at_quantile(0.50),
        scheduler_lag_p99_ns: lag_merged.value_at_quantile(0.99),
        scheduler_lag_p999_ns: lag_merged.value_at_quantile(0.999),
        arrival_latency_p50_ns: lat_merged.value_at_quantile(0.50),
        arrival_latency_p99_ns: lat_merged.value_at_quantile(0.99),
        arrival_latency_p999_ns: lat_merged.value_at_quantile(0.999),
        memory_rss_bytes: read_rss(),
        duration_ms: elapsed.as_millis() as u64,
    }
}

enum ExecuteError {
    Cancelled,
    Failed,
}

fn execute(cfg: &Config, deadline: Instant) -> Result<(), ExecuteError> {
    if cfg.deadline > Duration::ZERO && Instant::now() >= deadline {
        return Err(ExecuteError::Cancelled);
    }
    match cfg.mode.as_str() {
        "sidecar" => {
            if unixecho::round_trip(std::path::Path::new(&cfg.socket)).is_err() {
                return Err(ExecuteError::Failed);
            }
        }
        _ => {
            if httpclient::post_keepalive(&cfg.url).is_err() {
                return Err(ExecuteError::Failed);
            }
        }
    }
    if cfg.deadline > Duration::ZERO && Instant::now() >= deadline {
        return Err(ExecuteError::Cancelled);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::httpecho::EchoServer;
    use crate::unixecho::UnixEchoServer;

    #[test]
    fn short_http_loop() {
        let echo = EchoServer::start().expect("echo");
        let _ = run(Config {
            rate: 2000.0,
            duration: Duration::from_millis(500),
            workers: 2,
            max_inflight: 64,
            arrival: "constant".into(),
            mode: "http".into(),
            url: echo.base_url.clone(),
            socket: String::new(),
            deadline: Duration::from_millis(20),
        });
    }

    #[test]
    fn short_sidecar_loop() {
        let path = std::env::temp_dir().join("pfproto-rust-echo.sock");
        let srv = UnixEchoServer::start(&path).expect("unix");
        let _ = run(Config {
            rate: 250.0,
            duration: Duration::from_millis(250),
            workers: 2,
            max_inflight: 32,
            arrival: "poisson".into(),
            mode: "sidecar".into(),
            url: String::new(),
            socket: srv.path().to_string_lossy().into_owned(),
            deadline: Duration::ZERO,
        });
    }
}

fn read_rss() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            if let Some(kb) = rest.split_whitespace().next() {
                if let Ok(v) = kb.parse::<u64>() {
                    return v * 1024;
                }
            }
        }
    }
    0
}