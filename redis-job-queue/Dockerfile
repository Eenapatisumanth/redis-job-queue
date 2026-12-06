FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY jobqueue jobqueue
COPY examples examples
RUN useradd -m app
USER app
CMD ["python", "-m", "jobqueue.worker", "examples.tasks", "--queues", "high,default", "--concurrency", "2"]
