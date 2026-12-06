# Redis Distributed Job Queue

A reliable background-job system built from scratch on Redis, in the spirit of Celery, RQ and Sidekiq. Producers enqueue jobs through Python or HTTP, and any number of worker processes on any number of machines execute them. Jobs survive worker crashes, failures are retried with exponential backoff, and jobs that keep failing go to a dead-letter queue for inspection.

```
 producers / HTTP API                       Redis                               workers (N processes, M hosts)
 ───────────────────        ┌───────────────────────────────────┐        ──────────────────────────────
 enqueue("send_email") ───► │ ready:high   ready:default (LIST) │ ─LMOVE─►  processing:<worker> (LIST)
 enqueue(..., delay=60) ──► │ delayed (ZSET, score = run_at)    │            │ run task with timeout
                            │ job:<id> (HASH: status, result…)  │ ◄──────────┤ success → status=succeeded
                            │ dead (LIST)                       │ ◄──────────┤ failure → delayed (backoff) or dead
                            │ worker:<id> heartbeat (TTL)       │ ◄──────────┘ heartbeat every ttl/3
                            └───────────────────────────────────┘
                                       ▲ reaper: requeue jobs of workers whose heartbeat expired
```

## Features

- **At-least-once delivery** through the reliable-queue pattern. `LMOVE` atomically moves a job id from `ready` into the worker's own `processing` list, so a job is never "in flight but nowhere".
- **Crash recovery:** workers send heartbeats with a TTL. When a worker dies, any live worker's reaper requeues its jobs. A crash counts as an attempt, so a job that keeps killing workers ends up in the dead-letter queue.
- **Retries** with exponential backoff and full jitter (`uniform(0, min(cap, base·2^n))`), which avoids thundering-herd retries.
- **Dead-letter queue** with manual retry through the API.
- **Delayed and scheduled jobs** using a sorted set. Promotion is safe with many schedulers because `ZREM` succeeds for exactly one caller.
- **Priority queues:** workers drain `high` before `default`.
- **Idempotency keys:** `SET NX` makes it safe for clients to retry an enqueue.
- **Per-job timeouts**, graceful shutdown on SIGTERM, multi-process workers.
- **HTTP API** (FastAPI) for submitting jobs, polling status, retrying dead jobs and viewing stats.

## Quickstart

```bash
git clone https://github.com/Eenapatisumanth/redis-job-queue.git
cd redis-job-queue/redis-job-queue

docker compose up --build --scale worker=3
curl -X POST localhost:8000/jobs -H 'Content-Type: application/json' -H 'Idempotency-Key: welcome-42' \
     -d '{"task":"send_email","kwargs":{"to":"ada@example.com","subject":"Welcome"}}'
curl localhost:8000/jobs/<id>
curl localhost:8000/stats
```

From Python:

```python
from jobqueue.queue import Queue
from jobqueue.worker import task
import redis

@task("resize_image")
def resize_image(path, width): ...

q = Queue(redis.Redis())
job = q.enqueue("resize_image", "cat.png", 512, queue="high", max_retries=5)
q.enqueue("send_email", to="a@b.co", subject="Reminder", delay=3600)   # run in one hour
```

Run workers: `python -m jobqueue.worker examples.tasks --queues high,default --concurrency 4`

## Benchmark

`scripts/benchmark.py` with no-op jobs against a local Redis 7, measured with 2 worker processes on a 2-core VM that was also running another job:

| Metric | Throughput |
|---|---|
| Enqueue | ~11,500 jobs/s |
| Process (2 workers) | ~4,200 jobs/s, 3,000/3,000 succeeded |

The bottleneck is Redis round trips per job (claim, status update, complete). Batching claims or using Lua scripts would cut the number of round trips.

## Tests

`pytest` with `fakeredis` covers success, retry then dead-letter then manual retry, delayed jobs, priority ordering, idempotency, recovery from a crashed worker, unknown tasks, timeouts, backoff bounds, and 200 jobs across 5 competing workers with none lost or duplicated.

## Trade-offs

- **At-least-once, not exactly-once.** A worker can finish a job and crash before acknowledging it, so tasks should be idempotent. This is the same contract as SQS and Sidekiq.
- **A timed-out thread can't be killed in Python.** The job is marked failed and the worker carries on with a fresh executor. True isolation would need a subprocess for each job.
- **Redis is a single point of failure.** Production would use Redis Sentinel or Cluster with AOF persistence.
