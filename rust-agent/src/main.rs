mod client;
mod tailer;

use std::env;
use std::path::PathBuf;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use client::TcpClient;
use tailer::LogEvent;

struct Config {
    file: PathBuf,
    addr: String,
    agent_id: String,
    batch_size: usize,
    flush_ms: u64,
    from_start: bool,
}

fn parse_args() -> Config {
    let mut args = env::args().skip(1);
    let mut cfg = Config {
        file: PathBuf::from("../sample.log"),
        addr: "127.0.0.1:9000".to_string(),
        agent_id: "rust-agent-1".to_string(),
        batch_size: 50,
        flush_ms: 500,
        from_start: false,
    };

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--file" => {
                if let Some(v) = args.next() {
                    cfg.file = PathBuf::from(v);
                }
            }
            "--addr" => {
                if let Some(v) = args.next() {
                    cfg.addr = v;
                }
            }
            "--agent-id" => {
                if let Some(v) = args.next() {
                    cfg.agent_id = v;
                }
            }
            "--batch-size" => {
                if let Some(v) = args.next().and_then(|s| s.parse().ok()) {
                    cfg.batch_size = v;
                }
            }
            "--flush-ms" => {
                if let Some(v) = args.next().and_then(|s| s.parse().ok()) {
                    cfg.flush_ms = v;
                }
            }
            "--from-start" => {
                cfg.from_start = true;
            }
            _ => {}
        }
    }
    cfg
}

fn main() {
    let cfg = parse_args();
    let (tx, rx) = mpsc::sync_channel::<LogEvent>(1024);

    let file_path = cfg.file.clone();
    let from_start = cfg.from_start;
    thread::spawn(move || {
        if let Err(e) = tailer::tail_file(&file_path, from_start, tx) {
            eprintln!("[agent] tailer error on {:?}: {e}", file_path);
        }
    });

    let mut client = TcpClient::new(cfg.addr);
    let mut batch: Vec<LogEvent> = Vec::with_capacity(cfg.batch_size);
    let flush_interval = Duration::from_millis(cfg.flush_ms);
    let mut last_flush = Instant::now();

    loop {
        let timeout = flush_interval.saturating_sub(last_flush.elapsed());
        match rx.recv_timeout(timeout) {
            Ok(ev) => {
                batch.push(ev);
                if batch.len() >= cfg.batch_size {
                    client.send_batch(&cfg.agent_id, &batch);
                    batch.clear();
                    last_flush = Instant::now();
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                if !batch.is_empty() {
                    client.send_batch(&cfg.agent_id, &batch);
                    batch.clear();
                }
                last_flush = Instant::now();
            }
            Err(RecvTimeoutError::Disconnected) => {
                if !batch.is_empty() {
                    client.send_batch(&cfg.agent_id, &batch);
                }
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::client::encode_frame;
    use super::tailer::LogEvent;

    #[test]
    fn frame_has_valid_length_prefix() {
        let events = vec![LogEvent::from_line("app.log", "ERROR something failed")];
        let frame = encode_frame("agent-\"1", &events);
        let len = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
        assert_eq!(len, frame.len() - 4);
        let payload = std::str::from_utf8(&frame[4..]).unwrap();
        assert!(payload.contains(r#""level":"ERROR""#));
        assert!(payload.contains(r#""agent_id":"agent-\"1""#));
    }
}
