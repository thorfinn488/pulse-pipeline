# Pulse Pipeline

A small, runnable log-ingestion demo built with a Rust file-tailing agent and a Go TCP/HTTP collector. It demonstrates length-prefixed networking, bounded queues, concurrent ingestion, in-memory storage, and basic operational metrics.

## Architecture

```text
log file -> Rust agent -> framed JSON over TCP -> Go collector -> ring buffer
                                                           -> GET /logs
                                                           -> GET /metrics
                                                           -> GET /healthz
                                                           -> live dashboard
```

- **Rust agent (`rust-agent/`)** tails an append-only file, batches lines by size or time, and reconnects to the collector with exponential backoff.
- **Go collector (`go-collector/`)** accepts TCP batches, processes them on a worker pool, and serves recent events and counters over HTTP.
- **Dashboard (`go-collector/web/`)** is embedded in the Go binary and displays live events, collector health, and ingestion metrics. No frontend package manager or external assets are required.
- The collector's bounded ingestion queue drops a batch when overloaded and increments `pulse_events_dropped_total`.
- The ring buffer keeps only its configured capacity. Data is in memory and is lost when the collector exits.

The file tailer currently follows appends only; log rotation and truncation are not handled yet. The TCP endpoint is unauthenticated, so use this project as a local demo rather than exposing it to an untrusted network.

## Requirements

- Go 1.22 or later
- Rust stable and Cargo

## Run the demo

Start the collector in one terminal:

```powershell
cd go-collector
go run . -tcp :9000 -http :8080 -workers 4 -capacity 5000
```

In another terminal, run the agent from its directory. `--from-start` sends the sample lines already in the file; omit it to wait for new lines.

```powershell
cd rust-agent
cargo run -- --file ..\sample.log --addr 127.0.0.1:9000 --batch-size 5 --flush-ms 500 --from-start
```

Append a line to the file while the agent is running to see live ingestion:

```powershell
Add-Content ..\sample.log 'ERROR demo event from PowerShell'
```

Query the collector:

```powershell
Start-Process http://localhost:8080
curl.exe http://localhost:8080/healthz
curl.exe "http://localhost:8080/logs?limit=20"
curl.exe "http://localhost:8080/logs?level=ERROR&limit=20"
curl.exe http://localhost:8080/metrics
```

The dashboard at `http://localhost:8080` refreshes every three seconds. Use its event search and severity filter to explore incoming logs.

### Preview the dashboard without Go

The collector serves the dashboard and API together. If Go is not installed yet, you can still preview the interface with Python's static server; preview mode is clearly labeled and uses illustrative sample data rather than live collector metrics:

```powershell
python -m http.server 8765 --bind 127.0.0.1 --directory .\go-collector\web
Start-Process "http://localhost:8765/?preview=1"
```

Stop the preview server with `Ctrl+C`. For live data, install Go and follow the full demo above.

`/logs` returns events in chronological order, oldest first. Its default limit is 50; accepted limits are 1–500. `/metrics` exposes Prometheus text-format counters for received events, dropped events, and processed batches.

## Wire protocol

Each TCP frame is a four-byte unsigned big-endian payload length followed by that many UTF-8 bytes containing a JSON batch:

```json
{"agent_id":"rust-agent-1","events":[{"timestamp":"1730000000","level":"ERROR","source":"../sample.log","message":"disk is full"}]}
```

The collector rejects empty frames and payloads larger than 10 MiB. Rust JSON encoding escapes quotes, backslashes, and control characters.

## Tests

Run the Go and Rust tests from their respective directories:

```powershell
cd go-collector
go test ./...

cd ..\rust-agent
cargo fmt --check
cargo test
```
