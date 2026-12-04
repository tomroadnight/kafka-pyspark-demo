FROM python:3.14-slim

WORKDIR /app
COPY requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

RUN groupadd --system app && useradd --system --gid app --home-dir /app app
COPY --chown=app:app . .
RUN chmod 755 entrypoint.sh
USER app

ENTRYPOINT ["./entrypoint.sh"]
CMD ["run"]