FROM python:3.14-slim

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY spark-worker/requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

RUN groupadd --system app && useradd --system --gid app --home-dir /app app
COPY --chown=app:app spark-worker/worker.py .
COPY --chown=app:app spark-worker/entrypoint.sh .
COPY --chown=app:app spark-worker/test_worker.py .
USER app

CMD ["/bin/sh", "/app/entrypoint.sh"]
