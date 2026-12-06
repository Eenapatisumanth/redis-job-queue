import time

import fakeredis
import pytest

from jobqueue.queue import JobStatus, Queue, backoff_delay
from jobqueue.worker import Worker, task

calls = []


@task("add")
def add(a, b):
    return a + b


@task("boom")
def boom():
    raise ValueError("bad input")


@task("slow")
def slow():
    time.sleep(1)


@pytest.fixture
def q():
    return Queue(fakeredis.FakeRedis())


def run_worker(q, queues=("default",), n=None):
    return Worker(q, list(queues), worker_id="w1").run(max_jobs=n, poll=0)


def test_enqueue_and_process(q):
    job = q.enqueue("add", 2, 3)
    assert q.get(job.id).status == JobStatus.queued
    assert run_worker(q, n=1) == 1
    done = q.get(job.id)
    assert done.status == JobStatus.succeeded and done.result == "5" and done.attempts == 1
    assert q.r.llen(q.k("processing", "w1")) == 0


def test_failed_job_is_retried_then_dead_lettered(q):
    job = q.enqueue("boom", max_retries=2)
    for _ in range(3):
        run_worker(q, n=1)
        q.promote_due(now=time.time() + 1000)  # skip the backoff wait
    final = q.get(job.id)
    assert final.status == JobStatus.dead and final.attempts == 3
    assert "ValueError: bad input" in final.error
    assert q.stats()["dead"] == 1
    assert q.retry_dead(job.id) and q.get(job.id).status == JobStatus.queued


def test_delayed_jobs_wait_until_due(q):
    job = q.enqueue("add", 1, 1, delay=60)
    assert q.get(job.id).status == JobStatus.scheduled
    assert q.promote_due() == 0
    assert run_worker(q, n=1) == 0
    assert q.promote_due(now=time.time() + 61) == 1
    run_worker(q, n=1)
    assert q.get(job.id).status == JobStatus.succeeded


def test_priority_queues(q):
    low = q.enqueue("add", 0, 0, queue="default")
    high = q.enqueue("add", 1, 1, queue="high")
    w = Worker(q, ["high", "default"], worker_id="w1")
    first = q.claim(w.queues, w.id, block=0)
    assert first.id == high.id
    assert q.claim(w.queues, w.id, block=0).id == low.id


def test_idempotency_key_deduplicates(q):
    a = q.enqueue("add", 1, 2, idempotency_key="order-42")
    b = q.enqueue("add", 1, 2, idempotency_key="order-42")
    assert a.id == b.id
    assert q.r.llen(q.k("ready", "default")) == 1


def test_crashed_worker_jobs_are_recovered(q):
    job = q.enqueue("add", 4, 4)
    q.heartbeat("crashy", ttl=15)
    claimed = q.claim(["default"], "crashy", block=0)
    assert claimed.id == job.id
    q.r.delete(q.k("worker", "crashy"))  # heartbeat expired: the worker died mid-job
    assert q.reap_dead_workers() == 1
    run_worker(q, n=1)
    assert q.get(job.id).status == JobStatus.succeeded


def test_unknown_task_fails(q):
    job = q.enqueue("does_not_exist", max_retries=0)
    run_worker(q, n=1)
    assert q.get(job.id).status == JobStatus.dead


def test_timeout(q):
    job = q.enqueue("slow", timeout=0.1, max_retries=0)
    run_worker(q, n=1)
    j = q.get(job.id)
    assert j.status == JobStatus.dead and "timed out" in j.error


def test_backoff_is_bounded_and_grows():
    assert all(0 <= backoff_delay(1) <= 2 for _ in range(100))
    assert max(backoff_delay(6) for _ in range(200)) > 2
    assert all(backoff_delay(30, cap=60) <= 60 for _ in range(100))


def test_no_job_lost_with_many_workers(q):
    ids = [q.enqueue("add", i, i).id for i in range(200)]
    workers = [Worker(q, ["default"], worker_id=f"w{i}") for i in range(5)]
    processed = 0
    while q.r.llen(q.k("ready", "default")):
        for w in workers:
            processed += w.run(max_jobs=7, poll=0)
    assert processed == 200
    assert all(q.get(i).status == JobStatus.succeeded for i in ids)
