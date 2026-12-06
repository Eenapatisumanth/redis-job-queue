"""HTTP API for submitting and inspecting jobs.

    uvicorn jobqueue.api:app
"""
from __future__ import annotations

import os

import redis
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from .queue import Queue

app = FastAPI(title="Job Queue API")
queue = Queue(redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0")))


class JobRequest(BaseModel):
    task: str
    args: list = Field(default_factory=list)
    kwargs: dict = Field(default_factory=dict)
    queue: str = "default"
    delay: float = Field(0, ge=0)
    max_retries: int = Field(3, ge=0, le=20)


@app.post("/jobs", status_code=202)
def submit(req: JobRequest, idempotency_key: str | None = Header(None)) -> dict:
    job = queue.enqueue(req.task, *req.args, queue=req.queue, delay=req.delay, max_retries=req.max_retries,
                        idempotency_key=idempotency_key, **req.kwargs)
    return {"id": job.id, "status": job.status}


@app.get("/jobs/{job_id}")
def status(job_id: str) -> dict:
    job = queue.get(job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    return job.__dict__


@app.post("/jobs/{job_id}/retry")
def retry(job_id: str) -> dict:
    if not queue.retry_dead(job_id):
        raise HTTPException(409, "job is not in the dead-letter queue")
    return {"id": job_id, "status": "queued"}


@app.get("/stats")
def stats(queues: str = "high,default") -> dict:
    return queue.stats(queues.split(","))
