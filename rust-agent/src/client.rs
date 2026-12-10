use std::io::Write;
use std::net::TcpStream;
use std::thread;
use std::time::Duration;

use crate::tailer::{escape_json, LogEvent};

/// Encodes a batch of LogEvents into a 4-byte big-endian length-prefixed JSON frame.
pub fn encode_frame(agent_id: &str, events: &[LogEvent]) -> Vec<u8> {
    let mut json = String::from(r#"{"agent_id":""#);
    json.push_str(&escape_json(agent_id));
    json.push_str(r#"","events":["#);
    for (i, ev) in events.iter().enumerate() {
        if i > 0 {
            json.push(',');
        }
        json.push_str(&ev.to_json());
    }
    json.push_str("]}");

    let payload = json.as_bytes();
    let len = payload.len() as u32;
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// Persistent TCP client with exponential backoff reconnect.
pub struct TcpClient {
    addr: String,
    stream: Option<TcpStream>,
}

impl TcpClient {
    pub fn new(addr: String) -> Self {
        Self { addr, stream: None }
    }

    fn ensure_connected(&mut self) -> &mut TcpStream {
        let mut backoff_ms = 200u64;
        while self.stream.is_none() {
            match TcpStream::connect(&self.addr) {
                Ok(s) => {
                    let _ = s.set_nodelay(true);
                    eprintln!("[agent] connected to collector at {}", self.addr);
                    self.stream = Some(s);
                }
                Err(e) => {
                    eprintln!("[agent] connect failed ({e}); retrying in {backoff_ms}ms");
                    thread::sleep(Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(5000);
                }
            }
        }
        self.stream.as_mut().expect("stream must be connected")
    }

    pub fn send_batch(&mut self, agent_id: &str, events: &[LogEvent]) {
        if events.is_empty() {
            return;
        }
        let frame = encode_frame(agent_id, events);
        loop {
            let stream = self.ensure_connected();
            match stream.write_all(&frame) {
                Ok(()) => return,
                Err(e) => {
                    eprintln!("[agent] write failed ({e}); reconnecting...");
                    self.stream = None;
                }
            }
        }
    }
}
