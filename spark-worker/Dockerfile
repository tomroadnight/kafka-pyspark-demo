FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY spark-worker/requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

COPY backend/debug_utils.py .
COPY spark-worker/worker.py .

CMD ["python", "worker.py"]
