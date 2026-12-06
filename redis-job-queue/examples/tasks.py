"""Example task functions. Run a worker with: python -m jobqueue.worker examples.tasks"""
import random
import time

from jobqueue.worker import task


@task("send_email")
def send_email(to: str, subject: str) -> dict:
    time.sleep(0.05)  # pretend to call an email provider
    return {"to": to, "subject": subject, "sent": True}


@task("resize_image")
def resize_image(path: str, width: int) -> str:
    time.sleep(0.1)
    return f"{path.rsplit('.', 1)[0]}_{width}w.jpg"


@task("flaky")
def flaky(fail_rate: float = 0.5) -> str:
    """Fails randomly to demonstrate retries with backoff."""
    if random.random() < fail_rate:
        raise ConnectionError("upstream service unavailable")
    return "ok"


@task("noop")
def noop() -> None:
    return None
