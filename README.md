# Concurrent Job Processing System

A small REST-based job processing system written in Go. It accepts jobs over HTTP and processes them concurrently using a fixed-size worker pool.

## Features

- Multiple workers implemented with goroutines.
- Buffered channel used as the job queue.
- Job states: `PENDING`, `PROCESSING`, `COMPLETED`, `FAILED`.
- Configurable retry count (`max_retries`).
- Mutex-protected in-memory job storage.
- `sync.WaitGroup` to wait for workers during shutdown.
- Graceful HTTP shutdown and queue draining.
- REST endpoints to submit and inspect jobs.
- No third-party dependencies.

## Requirements

- Go 1.22 or newer.

## Run on Windows (PowerShell)

From the project root:

```powershell
go run ./cmd/server
```

The server listens on `http://localhost:8080`.

## API

### 1. Health check

```http
GET /health
```

### 2. Submit a job

```http
POST /jobs
Content-Type: application/json
```

Example body:

```json
{
  "type": "report",
  "payload": {
    "name": "weekly-report"
  },
  "max_retries": 2
}
```

The API returns `202 Accepted` and the newly created job, initially with `PENDING` status. Workers then process it asynchronously.

To demonstrate retries, set `fail_first_attempts` in the payload:

```json
{
  "type": "demo",
  "payload": {
    "fail_first_attempts": 2
  },
  "max_retries": 3
}
```

That job fails its first two attempts and succeeds on the third.

### 3. Get a job

```http
GET /jobs/{id}
```

### 4. List jobs

```http
GET /jobs
```

## Test with PowerShell

Submit a normal job:

```powershell
$body = @{
    type = "report"
    payload = @{ name = "weekly-report" }
    max_retries = 2
} | ConvertTo-Json -Depth 5

$response = Invoke-RestMethod -Method Post -Uri http://localhost:8080/jobs -ContentType "application/json" -Body $body
$response
```

Save the returned ID and check its status:

```powershell
Invoke-RestMethod -Method Get -Uri "http://localhost:8080/jobs/$($response.id)"
```

Submit a job that exercises retry behavior:

```powershell
$retryBody = @{
    type = "demo"
    payload = @{ fail_first_attempts = 2 }
    max_retries = 3
} | ConvertTo-Json -Depth 5

$retryJob = Invoke-RestMethod -Method Post -Uri http://localhost:8080/jobs -ContentType "application/json" -Body $retryBody
$retryJob
```

Check all jobs:

```powershell
Invoke-RestMethod -Method Get -Uri http://localhost:8080/jobs
```

## Run tests and race detector

```powershell
go test ./...
go test -race ./...
```

## Project structure

```text
concurrent-job-processor/
├── cmd/
│   └── server/
│       └── main.go
├── internal/
│   ├── api/
│   │   └── handler.go
│   ├── job/
│   │   ├── manager.go
│   │   └── model.go
│   └── worker/
│       └── worker.go
├── .gitignore
├── go.mod
└── README.md
```

## Design overview

1. The API validates a request and asks the job manager to submit it.
2. The manager creates a unique ID, stores the job under a mutex, and sends it to a buffered channel.
3. A fixed number of goroutines consume jobs from the channel.
4. Each worker updates the job status and executes the task.
5. Failed attempts are retried up to `max_retries`; the job is marked `FAILED` after the final unsuccessful attempt.
6. On shutdown, the HTTP server stops accepting requests, the queue is closed, workers finish queued work, and the wait group ensures all workers have exited.

## Notes and limitations

- Job data is stored in memory. Restarting the server clears all jobs.
- The `execute` function simulates work with a short delay. Replace it with real task-specific logic for production use.
- The retry delay is a simple increasing delay, not a production-grade backoff strategy.
- The queue capacity is 100 and the worker count is 4 in the current server configuration.
