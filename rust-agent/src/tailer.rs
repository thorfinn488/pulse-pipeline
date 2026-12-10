use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::Path;
use std::sync::mpsc::SyncSender;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A single parsed log event ready for batching.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEvent {
    pub timestamp: String,
    pub level: String,
    pub source: String,
    pub message: String,
}

impl LogEvent {
    pub fn from_line(source: &str, line: &str) -> Self {
        let trimmed = line.trim();
        let level = if trimmed.contains("ERROR") {
            "ERROR"
        } else if trimmed.contains("WARN") {
            "WARN"
        } else {
            "INFO"
        };

        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        Self {
            timestamp: format!("{secs}"),
            level: level.to_string(),
            source: source.to_string(),
            message: trimmed.to_string(),
        }
    }

    pub fn to_json(&self) -> String {
        format!(
            r#"{{"timestamp":"{}","level":"{}","source":"{}","message":"{}"}}"#,
            escape_json(&self.timestamp),
            escape_json(&self.level),
            escape_json(&self.source),
            escape_json(&self.message),
        )
    }
}

pub(crate) fn escape_json(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c <= '\u{1f}' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Tails `path` from the end (or start if `from_start` is true) and sends events into a bounded channel.
pub fn tail_file(path: &Path, from_start: bool, tx: SyncSender<LogEvent>) -> std::io::Result<()> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    if !from_start {
        reader.seek(SeekFrom::End(0))?;
    }

    let source = path.to_string_lossy().to_string();
    let mut line = String::new();

    loop {
        line.clear();
        let bytes = reader.read_line(&mut line)?;
        if bytes == 0 {
            thread::sleep(Duration::from_millis(100));
            continue;
        }
        let event = LogEvent::from_line(&source, &line);
        if tx.send(event).is_err() {
            // Receiver dropped; exit cleanly.
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{escape_json, LogEvent};

    #[test]
    fn json_escaping_handles_control_characters() {
        let event = LogEvent::from_line("app.log", "quoted \"message\"");
        let json = event.to_json();

        assert!(json.contains(r#"quoted \"message\""#));
        assert_eq!(
            escape_json("nul:\0 bell:\u{0007}"),
            r#"nul:\u0000 bell:\u0007"#
        );
    }
}
