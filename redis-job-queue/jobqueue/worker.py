"""Worker process: claims jobs, runs registered task functions, reports results.

    python -m jobqueue.worker examples.tasks --queues high,default --concurrency 4
"""
from __future__ import annotations

import argparse
import importlib
import logging
import multiprocessing as mp
import os
import signal
import socket
import threading
import time
import traceback
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout

import redis

from .queue import Job, Queue

log = logging.getLogger("jobqueue.worker")
REGISTRY: dict[str, Callable] = {}


def task(name: str | None = None):
    """Decorator that registers a function so workers can run it by name."""

    def wrap(fn: Callable) -> Callable:
        REGISTRY[name or f"{fn.__module__}.{fn.__name__}"] = fn
        fn.task_name = name or f"{fn.__module__}.{fn.__name__}"
        return fn

    return wrap


class Worker:
    def __init__(self, queue: Queue, queues: list[str], worker_id: str | None = None, heartbeat_ttl: int = 15):
        self.q = queue
        self.queues = queues
        self.id = worker_id or f"{socket.gethostname()}-{os.getpid()}-{threading.get_ident() % 10000}"
        self.ttl = heartbeat_ttl
        self._stop = threading.Event()
        self._executor = ThreadPoolExecutor(max_workers=1)

    def stop(self, *_):
        log.info("worker %s: shutting down after current job", self.id)
        self._stop.set()

    def run_one(self, job: Job) -> None:
        fn = REGISTRY.get(job.task)
        if fn is None:
            self.q.fail(job, self.id, f"unknown task {job.task!r}")
            return
        future = self._executor.submit(fn, *job.args, **job.kwargs)
        try:
            result = future.result(timeout=job.timeout)
        except FutureTimeout:
            status = self.q.fail(job, self.id, f"timed out after {job.timeout}s")
            log.warning("job %s timed out -> %s", job.id, status)
            # the stuck thread cannot be killed; start a fresh executor for the next job
            self._executor = ThreadPoolExecutor(max_workers=1)
        except Exception as exc:  # noqa: BLE001 - any task error is recorded on the job
            status = self.q.fail(job, self.id, "".join(traceback.format_exception_only(exc)).strip())
            log.warning("job %s (%s) failed attempt %d -> %s", job.id, job.task, job.attempts, status)
        else:
            self.q.complete(job, self.id, result)
            log.info("job %s (%s) succeeded", job.id, job.task)

    def run(self, max_jobs: int | None = None, poll: float = 1.0) -> int:
        done = 0
        last_beat = 0.0
        while not self._stop.is_set():
            now = time.time()
            if now - last_beat > self.ttl / 3:
                self.q.heartbeat(self.id, self.ttl)
                self.q.promote_due()
                self.q.reap_dead_workers()
                last_beat = now
            job = self.q.claim(self.queues, self.id, block=poll)
            if job is None:
                if max_jobs is not None:
                    break
                continue
            self.run_one(job)
            done += 1
            if max_jobs is not None and done >= max_jobs:
                break
        self.q.r.delete(self.q.k("worker", self.id))
        self.q.r.srem(self.q.k("workers"), self.id)
        return done


def _run_process(redis_url: str, module: str, queues: list[str]) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(processName)s %(message)s")
    importlib.import_module(module)  # registers @task functions
    w = Worker(Queue(redis.Redis.from_url(redis_url)), queues)
    signal.signal(signal.SIGTERM, w.stop)
    signal.signal(signal.SIGINT, w.stop)
    w.run()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("module", help="module that defines @task functions, e.g. examples.tasks")
    p.add_argument("--queues", default="default", help="comma-separated, highest priority first")
    p.add_argument("--concurrency", type=int, default=1, help="number of worker processes")
    p.add_argument("--redis", default=os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    args = p.parse_args()
    queues = args.queues.split(",")
    procs = [mp.Process(target=_run_process, args=(args.redis, args.module, queues), name=f"worker-{i}")
             for i in range(args.concurrency)]
    for proc in procs:
        proc.start()
    try:
        for proc in procs:
            proc.join()
    except KeyboardInterrupt:
        for proc in procs:
            proc.terminate()


if __name__ == "__main__":
    main()
