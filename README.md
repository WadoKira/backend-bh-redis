# ML Training Job Scheduler

Distributed ML job scheduler with Redis queue, GPU-aware scheduling, and auto-scaling.

## Architecture

```
POST /jobs
    |
    v
Redis Job Queue
    |
    v
Scheduler (least-load + GPU-aware + deadline-aware)
    |
 -------------------------
 |          |            |
Worker1   Worker2     Worker3   (auto-scaled)
(GPU)      (CPU)       (GPU)
    |
    v
Auto-Scaler (watches queue depth every 3s)
```

## Setup

```bash
# Requires Redis running locally on port 6379
npm install
npm start
```

## API

### Submit a job
```bash
curl -X POST http://localhost:3000/jobs \
  -H "Content-Type: application/json" \
  -d '{"dataset": "imagenet", "epochs": 50, "requiresGPU": true}'
```

### Check job status
```bash
curl http://localhost:3000/jobs/<jobId>
```

### Dashboard (queue + workers)
```bash
curl http://localhost:3000/dashboard
```

## Scheduling Algorithms

| Algorithm | Trigger |
|---|---|
| Least-load | Always — picks worker with fewest active jobs |
| GPU-aware | `requiresGPU: true` routes only to GPU workers |
| Deadline-aware | `deadlineMs` set — filters workers that can finish in time |

## Auto-Scaling Rules

| Condition | Action |
|---|---|
| `queue / workers > 3` | Spawn new worker (GPU if queue > 2) |
| `queue == 0 && idle workers > 1` | Terminate one idle worker |
| Hard limits | Min 1 worker, Max 6 workers |
