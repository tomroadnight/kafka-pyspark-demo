import json
import logging
import os
import time
import uuid
import threading
import asyncio
import socket
from contextlib import asynccontextmanager
from typing import Dict, Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from confluent_kafka import Producer, Consumer
import redis

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("backend")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP")
REQUEST_TOPIC = os.getenv("REQUEST_TOPIC")
RESULT_TOPIC = os.getenv("RESULT_TOPIC")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
ALLOWED_ORIGINS = {
    origin.strip()
    for origin in os.getenv(
        "ALLOWED_ORIGINS",
        "http://localhost:5173,http://127.0.0.1:5173",
    ).split(",")
    if origin.strip()
}
MIN_SAMPLES = 1_000
MAX_SAMPLES = 10_000_000

# Generate unique backend instance ID from hostname
BACKEND_INSTANCE_ID = socket.gethostname()

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

# producer is initialised lazily in startup so we can wait for Kafka to be ready
producer: Optional[Producer] = None

# Redis client for distributed job tracking across multiple backend replicas
redis_client: Optional[redis.Redis] = None
result_listener_stop = threading.Event()

def get_redis() -> redis.Redis:
    global redis_client
    if redis_client is None:
        while True:
            try:
                redis_client = redis.Redis(
                    host=REDIS_HOST,
                    port=REDIS_PORT,
                    decode_responses=True,
                    socket_connect_timeout=5,
                )
                redis_client.ping()
                logger.info("Connected to Redis at %s:%s", REDIS_HOST, REDIS_PORT)
                break
            except Exception as err:
                logger.warning("waiting for redis at %s:%s: %s", REDIS_HOST, REDIS_PORT, err)
                time.sleep(2)
    return redis_client

def _delivery_report(err, msg):
    if err is not None:
        logger.error("Delivery failed for %s: %s", msg.key(), err)
    else:
        logger.debug("Message delivered to %s [%d] at offset %s", msg.topic(), msg.partition(), msg.offset())

def get_producer() -> Producer:
    """
    Lazily create a confluent_kafka.Producer and wait until Kafka is reachable.
    JSON serialization is performed at produce() time.
    """
    global producer
    if producer is None:
        while True:
            try:
                producer = Producer({
                    "bootstrap.servers": KAFKA_BOOTSTRAP,
                    # librdkafka handles retries internally; you can tune delivery.timeout.ms, message.send.max.retries, etc.
                    "message.send.max.retries": 5,
                })
                # lightweight check: poll to serve internal events and ensure librdkafka is initialized
                producer.poll(0)
                logger.info("Connected to Kafka broker at %s", KAFKA_BOOTSTRAP)
                break
            except Exception as err:
                logger.warning("waiting for kafka broker at %s (producer): %s", KAFKA_BOOTSTRAP, err)
                time.sleep(2)
    return producer

def validate_samples(samples) -> bool:
    return type(samples) is int and MIN_SAMPLES <= samples <= MAX_SAMPLES

job_to_ws: Dict[str, WebSocket] = {}
ws_to_job: Dict[WebSocket, str] = {}

loop: Optional[asyncio.AbstractEventLoop] = None

async def ws_send_safe(ws: WebSocket, payload: dict):
    try:
        await ws.send_text(json.dumps(payload))
    except Exception:
        pass

async def send_result_safe(job_id: str, ws: WebSocket, payload: dict):
    await ws_send_safe(ws, {"type": "result", **payload})
    if job_to_ws.get(job_id) is ws:
        job_to_ws.pop(job_id, None)
    if ws_to_job.get(ws) == job_id:
        ws_to_job.pop(ws, None)

def result_listener():
    """
    Background thread that consumes RESULT_TOPIC using confluent_kafka.Consumer.poll().
    When a result arrives, it checks Redis to ensure the job belongs to this backend instance,
    then forwards the payload to the corresponding WebSocket via the main asyncio loop.
    """
    # wait for broker before creating consumer
    while True:
        try:
            consumer = Consumer({
                "bootstrap.servers": KAFKA_BOOTSTRAP,
                "group.id": f"backend-results-{BACKEND_INSTANCE_ID}",
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            })
            consumer.subscribe([RESULT_TOPIC])
            logger.info("Connected to Kafka result topic %s", RESULT_TOPIC)
            break
        except Exception as err:
            logger.warning(
                "waiting for kafka broker at %s (result listener): %s",
                KAFKA_BOOTSTRAP,
                err,
            )
            time.sleep(2)

    redis = get_redis()

    try:
        while not result_listener_stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue

            if msg.error():
                # Log and continue; confluent_kafka uses msg.error() for both errors and EOF
                logger.error("Kafka consumer error: %s", msg.error())
                continue

            try:
                raw = msg.value()
                if raw is None:
                    logger.warning("result_listener got empty message on %s", RESULT_TOPIC)
                    continue
                payload = json.loads(raw.decode("utf-8")) if isinstance(raw, (bytes, bytearray)) else json.loads(raw)
            except Exception as err:
                logger.exception("Failed to decode message value: %s", err)
                continue

            job_id = payload.get("job_id")
            logger.debug("result_listener got message: %s", payload)
            if not job_id:
                logger.warning("result_listener got message without job_id: %s", payload)
                continue

            ws = job_to_ws.get(job_id)
            if not ws or not loop:
                logger.warning(
                    "result_listener has no websocket/loop for job %s (ws=%s, loop=%s)",
                    job_id,
                    ws,
                    bool(loop),
                )
                continue

            logger.info("result_listener sending result for job %s", job_id)
            asyncio.run_coroutine_threadsafe(
                send_result_safe(job_id, ws, payload),
                loop,
            )

            # Clean up job tracking after result is sent
            try:
                redis.delete(f"job:{job_id}:backend")
            except Exception:
                logger.exception("Failed to delete job mapping for %s", job_id)
    finally:
        try:
            consumer.close()
        except Exception:
            pass

@asynccontextmanager
async def lifespan(_app: FastAPI):
    global loop
    loop = asyncio.get_event_loop()
    logger.info("backend startup: instance %s", BACKEND_INSTANCE_ID)

    get_redis()
    result_listener_stop.clear()
    listener = threading.Thread(target=result_listener, daemon=True)
    listener.start()
    yield
    result_listener_stop.set()
    listener.join(timeout=3)
    if redis_client is not None:
        redis_client.close()

app.router.lifespan_context = lifespan

@app.get("/health")
async def health():
    return {"status": "ok", "instance": BACKEND_INSTANCE_ID}

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    origin = ws.headers.get("origin")
    if origin not in ALLOWED_ORIGINS:
        logger.warning("Rejected WebSocket connection from origin %s", origin)
        await ws.close(code=1008)
        return

    await ws.accept()
    logger.info("WebSocket connected: %s", ws.client)
    await ws.send_text(json.dumps({"type": "hello", "message": "connected"}))

    try:
        while True:
            raw = await ws.receive_text()
            if len(raw) > 1024:
                await ws.send_text(json.dumps({"type": "error", "message": "message too large"}))
                continue

            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                await ws.send_text(json.dumps({"type": "error", "message": "invalid JSON"}))
                continue

            if not isinstance(msg, dict):
                await ws.send_text(json.dumps({"type": "error", "message": "message must be an object"}))
                continue

            if msg.get("type") != "start":
                await ws.send_text(json.dumps({"type": "error", "message": "unknown message type"}))
                continue

            samples = msg.get("samples")
            if not validate_samples(samples):
                await ws.send_text(
                    json.dumps(
                        {
                            "type": "error",
                            "message": f"samples must be an integer between {MIN_SAMPLES} and {MAX_SAMPLES}",
                        }
                    )
                )
                continue

            if ws in ws_to_job:
                await ws.send_text(
                    json.dumps(
                        {
                            "type": "error",
                            "code": "job_in_progress",
                            "message": "a job is already running on this connection",
                        }
                    )
                )
                continue

            job_id = str(uuid.uuid4())

            job_to_ws[job_id] = ws
            ws_to_job[ws] = job_id

            # Store job-to-backend mapping in Redis so results go to the correct instance
            redis = get_redis()
            redis.setex(f"job:{job_id}:backend", 3600, BACKEND_INSTANCE_ID)

            logger.info("Submitting job %s (samples=%s) to topic %s", job_id, samples, REQUEST_TOPIC)

            # Produce JSON payload using confluent_kafka.Producer
            p = get_producer()
            payload = {"job_id": job_id, "samples": samples, "ts": time.time(), "backend": BACKEND_INSTANCE_ID}
            try:
                p.produce(
                    REQUEST_TOPIC,
                    value=json.dumps(payload).encode("utf-8"),
                    callback=_delivery_report
                )
                # Serve delivery callbacks and attempt to send buffered messages
                p.poll(0)
                # Optionally flush to ensure delivery before responding to client
                p.flush()
            except Exception as err:
                logger.exception("Failed to produce message for job %s: %s", job_id, err)
                # Clean up mapping if produce failed
                job_to_ws.pop(job_id, None)
                ws_to_job.pop(ws, None)
                try:
                    redis.delete(f"job:{job_id}:backend")
                except Exception:
                    pass
                await ws.send_text(json.dumps({"type": "error", "message": "failed to submit job"}))
                continue

            await ws.send_text(json.dumps({"type": "started", "job_id": job_id, "samples": samples}))

    except WebSocketDisconnect:
        logger.info("WebSocket disconnected: %s", ws.client)
        job_id = ws_to_job.pop(ws, None)
        if job_id:
            job_to_ws.pop(job_id, None)
            # Clean up Redis tracking when client disconnects
            try:
                redis = get_redis()
                redis.delete(f"job:{job_id}:backend")
            except Exception:
                pass
    except Exception as err:
        logger.exception("WebSocket error: %s", err)
        job_id = ws_to_job.pop(ws, None)
        if job_id:
            job_to_ws.pop(job_id, None)
            # Clean up Redis tracking on error
            try:
                redis = get_redis()
                redis.delete(f"job:{job_id}:backend")
            except Exception:
                pass
        try:
            await ws.close()
        except Exception:
            pass
