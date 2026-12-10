mod httpecho;
mod httpclient;
mod scheduler;
mod unixecho;

use scheduler::{Config, Report};
use std::env;
use std::path::PathBuf;
use std::time::Duration;

fn main() {
    let mut rate = 1000.0;
    let mut duration = Duration::from_secs(3);
    let mut workers = 4usize;
    let mut url = String::new();
    let mut mode = "http".to_string();
    let mut socket = String::new();
    let mut arrival = "constant".to_string();
    let mut inflight = 256usize;
    let mut deadline = Duration::from_millis(50);
    let mut json_out: Option<PathBuf> = None;

    let mut args = env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "-rate" | "--rate" => rate = args.next().expect("rate").parse().expect("rate"),
            "-duration" | "--duration" => duration = parse_duration(&args.next().expect("duration")),
            "-workers" | "--workers" => workers = args.next().expect("workers").parse().expect("workers"),
            "-url" | "--url" => url = args.next().expect("url"),
            "-mode" | "--mode" => mode = args.next().expect("mode"),
            "-socket" | "--socket" => socket = args.next().expect("socket"),
            "-arrival" | "--arrival" => arrival = args.next().expect("arrival"),
            "-inflight" | "--inflight" => inflight = args.next().expect("inflight").parse().expect("inflight"),
            "-deadline" | "--deadline" => deadline = parse_duration(&args.next().expect("deadline")),
            "-json" | "--json" => json_out = Some(PathBuf::from(args.next().expect("json"))),
            other => panic!("unknown flag {other}"),
        }
    }

    let cfg = Config {
        rate,
        duration,
        workers,
        max_inflight: inflight,
        arrival,
        mode,
        url,
        socket,
        deadline,
    };

    let report: Report = scheduler::run(cfg);
    let data = serde_json::to_string_pretty(&report).expect("json");
    if let Some(path) = json_out {
        std::fs::write(path, &data).expect("write json");
    }
    println!("{data}");
}

fn parse_duration(s: &str) -> Duration {
    if let Some(ms) = s.strip_suffix("ms") {
        let v: f64 = ms.parse().expect("ms");
        return Duration::from_secs_f64(v / 1000.0);
    }
    if let Some(sec) = s.strip_suffix('s') {
        let v: f64 = sec.parse().expect("s");
        return Duration::from_secs_f64(v);
    }
    Duration::from_secs(3)
}