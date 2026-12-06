"""Throughput benchmark against a real Redis.

    docker run -d -p 6379:6379 redis:7
    python scripts/benchmark.py --jobs 5000 --workers 4
"""
import argparse
import multiprocessing as mp
import time

import redis

from jobqueue.queue import JobStatus, Queue
from jobqueue.worker import Worker


def work(url: str, n: int) -> None:
    import examples.tasks  # noqa: F401  registers tasks

    Worker(Queue(redis.Redis.from_url(url)), ["bench"]).run(max_jobs=n, poll=0.5)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--jobs", type=int, default=5000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--redis", default="redis://localhost:6379/15")
    a = p.parse_args()

    conn = redis.Redis.from_url(a.redis)
    conn.flushdb()
    q = Queue(conn)
    t0 = time.time()
    ids = [q.enqueue("noop", queue="bench").id for _ in range(a.jobs)]
    t1 = time.time()
    procs = [mp.Process(target=work, args=(a.redis, a.jobs)) for _ in range(a.workers)]
    for pr in procs:
        pr.start()
    while conn.llen(q.k("ready", "bench")) or any(conn.llen(q.k("processing", w.decode()))
                                                  for w in conn.smembers(q.k("workers"))):
        time.sleep(0.05)
    t2 = time.time()
    for pr in procs:
        pr.terminate()
    ok = sum(q.get(i).status == JobStatus.succeeded for i in ids)
    print(f"enqueue: {a.jobs / (t1 - t0):,.0f} jobs/s")
    print(f"process: {a.jobs / (t2 - t1):,.0f} jobs/s with {a.workers} workers ({ok}/{a.jobs} succeeded)")
