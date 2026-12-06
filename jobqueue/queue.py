"""A reliable, Redis-backed distributed job queue.

Redis keys (prefix `jq:` by default):

    jq:ready:<queue>        LIST    job ids waiting to run
    jq:processing:<worker>  LIST    job ids a worker has claimed (reliable-queue pattern)
    jq:delayed              ZSET    job ids scheduled for later, score = run-at timestamp
    jq:dead                 LIST    job ids that exhausted their retries
    jq:job:<id>             HASH    job data and status
    jq:worker:<worker>      STRING  heartbeat, expires if the worker dies
    jq:workers              SET     known worker ids
    jq:idem:<key>           STRING  idempotency key -> job id

Guarantees: at-least-once delivery. A job is moved atomically from `ready` to the
worker's own `processing` list (LMOVE), so it is never lost if the worker crashes
mid-job: the reaper notices the expired heartbeat and puts the job back.
"""
from __future__ import annotations

import json
import random
import time
import uuid
from dataclasses import asdict, dataclass, field
from enum import StrEnum

import redis


class JobStatus(StrEnum):
    queued = "queued"
    scheduled = "scheduled"
    running = "running"
    succeeded = "succeeded"
    failed = "failed"  # will be retried
    dead = "dead"  # gave up


@dataclass
class Job:
    task: str
    args: list = field(default_factory=list)
    kwargs: dict = field(default_factory=dict)
    queue: str = "default"
    max_retries: int = 3
    timeout: float = 300.0
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    status: JobStatus = JobStatus.queued
    attempts: int = 0
    result: str | None = None
    error: str | None = None
    created_at: float = field(default_factory=time.time)
    finished_at: float | None = None

    def to_hash(self) -> dict[str, str]:
        d = asdict(self)
        d["args"], d["kwargs"] = json.dumps(self.args), json.dumps(self.kwargs)
        return {k: "" if v is None else str(v) for k, v in d.items()}

    @classmethod
    def from_hash(cls, h: dict[str, str]) -> Job:
        def opt(key, cast=str):
            return cast(h[key]) if h.get(key) else None

        return cls(
            task=h["task"], args=json.loads(h["args"]), kwargs=json.loads(h["kwargs"]), queue=h["queue"],
            max_retries=int(h["max_retries"]), timeout=float(h["timeout"]), id=h["id"],
            status=JobStatus(h["status"]), attempts=int(h["attempts"]), result=opt("result"),
            error=opt("error"), created_at=float(h["created_at"]), finished_at=opt("finished_at", float),
        )


def backoff_delay(attempt: int, base: float = 1.0, cap: float = 300.0) -> float:
    """Exponential backoff with full jitter: uniform(0, min(cap, base * 2^attempt))."""
    return random.uniform(0, min(cap, base * 2 ** attempt))


class Queue:
    def __init__(self, conn: redis.Redis, prefix: str = "jq"):
        self.r = conn
        self.p = prefix

    # ---- key helpers ---------------------------------------------------------
    def k(self, *parts: str) -> str:
        return ":".join((self.p, *parts))

    # ---- producer API --------------------------------------------------------
    def enqueue(self, task: str, *args, queue: str = "default", delay: float = 0, max_retries: int = 3,
                timeout: float = 300.0, idempotency_key: str | None = None, **kwargs) -> Job:
        job = Job(task=task, args=list(args), kwargs=kwargs, queue=queue, max_retries=max_retries, timeout=timeout)
        if idempotency_key:
            # SET NX: only the first enqueue with this key wins; later calls return the original job
            if not self.r.set(self.k("idem", idempotency_key), job.id, nx=True, ex=86400):
                existing = self.r.get(self.k("idem", idempotency_key))
                return self.get(existing.decode() if isinstance(existing, bytes) else existing)
        pipe = self.r.pipeline()
        if delay > 0:
            job.status = JobStatus.scheduled
            pipe.hset(self.k("job", job.id), mapping=job.to_hash())
            pipe.zadd(self.k("delayed"), {job.id: time.time() + delay})
        else:
            pipe.hset(self.k("job", job.id), mapping=job.to_hash())
            pipe.lpush(self.k("ready", queue), job.id)
        pipe.execute()
        return job

    def get(self, job_id: str) -> Job | None:
        h = self.r.hgetall(self.k("job", job_id))
        if not h:
            return None
        return Job.from_hash({_s(k): _s(v) for k, v in h.items()})

    # ---- worker API ----------------------------------------------------------
    def claim(self, queues: list[str], worker_id: str, block: float = 1.0) -> Job | None:
        """Atomically move one job id from a ready list to this worker's processing list."""
        processing = self.k("processing", worker_id)
        for q in queues:  # queues listed first have priority
            job_id = self.r.lmove(self.k("ready", q), processing, "RIGHT", "LEFT")
            if job_id:
                break
        else:
            job_id = self.r.blmove(self.k("ready", queues[-1]), processing, block, "RIGHT", "LEFT") if block else None
            if not job_id:
                return None
        job = self.get(_s(job_id))
        if job is None:  # job hash was deleted; drop the orphan id
            self.r.lrem(processing, 1, job_id)
            return None
        job.status, job.attempts = JobStatus.running, job.attempts + 1
        self.r.hset(self.k("job", job.id), mapping={"status": job.status, "attempts": job.attempts})
        return job

    def complete(self, job: Job, worker_id: str, result) -> None:
        pipe = self.r.pipeline()
        pipe.hset(self.k("job", job.id), mapping={"status": JobStatus.succeeded, "result": json.dumps(result),
                                                  "finished_at": time.time(), "error": ""})
        pipe.lrem(self.k("processing", worker_id), 1, job.id)
        pipe.hincrby(self.k("stats"), "succeeded", 1)
        pipe.execute()

    def fail(self, job: Job, worker_id: str, error: str) -> JobStatus:
        """Schedule a retry with backoff, or move the job to the dead-letter list."""
        pipe = self.r.pipeline()
        pipe.lrem(self.k("processing", worker_id), 1, job.id)
        if job.attempts <= job.max_retries:
            status = JobStatus.failed
            pipe.zadd(self.k("delayed"), {job.id: time.time() + backoff_delay(job.attempts)})
            pipe.hincrby(self.k("stats"), "retried", 1)
        else:
            status = JobStatus.dead
            pipe.lpush(self.k("dead"), job.id)
            pipe.hincrby(self.k("stats"), "dead", 1)
        pipe.hset(self.k("job", job.id), mapping={"status": status, "error": error[:2000],
                                                  "finished_at": time.time()})
        pipe.execute()
        return status

    # ---- scheduler / maintenance --------------------------------------------
    def promote_due(self, now: float | None = None, batch: int = 100) -> int:
        """Move delayed jobs whose time has come onto their ready list.

        Safe with many schedulers running: ZREM returns 1 for exactly one caller.
        """
        now = now or time.time()
        moved = 0
        for raw in self.r.zrangebyscore(self.k("delayed"), 0, now, start=0, num=batch):
            job_id = _s(raw)
            if self.r.zrem(self.k("delayed"), job_id):
                queue = _s(self.r.hget(self.k("job", job_id), "queue") or "default")
                pipe = self.r.pipeline()
                pipe.hset(self.k("job", job_id), "status", JobStatus.queued)
                pipe.lpush(self.k("ready", queue), job_id)
                pipe.execute()
                moved += 1
        return moved

    def heartbeat(self, worker_id: str, ttl: int = 15) -> None:
        self.r.sadd(self.k("workers"), worker_id)
        self.r.set(self.k("worker", worker_id), time.time(), ex=ttl)

    def reap_dead_workers(self) -> int:
        """Requeue jobs held by workers whose heartbeat expired (crashed or killed)."""
        recovered = 0
        for raw in self.r.smembers(self.k("workers")):
            worker_id = _s(raw)
            if self.r.exists(self.k("worker", worker_id)):
                continue
            processing = self.k("processing", worker_id)
            while True:
                job_id = self.r.rpop(processing)
                if job_id is None:
                    break
                job = self.get(_s(job_id))
                if job is None:
                    continue
                # treat the crash as a failed attempt so a poison job cannot loop forever
                status = JobStatus.dead if job.attempts > job.max_retries else JobStatus.queued
                if status == JobStatus.dead:
                    self.r.lpush(self.k("dead"), job.id)
                else:
                    self.r.lpush(self.k("ready", job.queue), job.id)
                self.r.hset(self.k("job", job.id), mapping={"status": status, "error": "worker died"})
                recovered += 1
            self.r.srem(self.k("workers"), worker_id)
        return recovered

    def retry_dead(self, job_id: str) -> bool:
        """Manually requeue a dead-lettered job (resets its attempt counter)."""
        if not self.r.lrem(self.k("dead"), 1, job_id):
            return False
        job = self.get(job_id)
        self.r.hset(self.k("job", job_id), mapping={"status": JobStatus.queued, "attempts": 0})
        self.r.lpush(self.k("ready", job.queue), job_id)
        return True

    def stats(self, queues: list[str] | None = None) -> dict:
        queues = queues or ["default"]
        counters = {_s(k): int(v) for k, v in self.r.hgetall(self.k("stats")).items()}
        workers = self.r.smembers(self.k("workers"))
        return {
            "ready": {q: self.r.llen(self.k("ready", q)) for q in queues},
            "delayed": self.r.zcard(self.k("delayed")),
            "dead": self.r.llen(self.k("dead")),
            "workers_alive": sum(1 for w in workers if self.r.exists(self.k("worker", _s(w)))),
            **counters,
        }


def _s(v) -> str:
    return v.decode() if isinstance(v, bytes) else v
