import json
import logging
import os
import time
from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
from confluent_kafka import TopicPartition, Consumer, Producer
from confluent_kafka.admin import AdminClient

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("worker")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP")
REQUEST_TOPIC = os.getenv("REQUEST_TOPIC")
RESULT_TOPIC = os.getenv("RESULT_TOPIC")
MIN_SAMPLES = 1_000
MAX_SAMPLES = 10_000_000

producer = {}
spark = None

def get_producer(backend_id: str) -> Producer:
    global producer
    if producer.get(backend_id) is None:
        while True:
            try:
                producer[backend_id] = Producer({
                    "bootstrap.servers": KAFKA_BOOTSTRAP,
                    "retries": 5
                })

                # Test connectivity by polling internal events
                producer[backend_id].poll(0)

                logger.info("Connected to Kafka broker at %s", KAFKA_BOOTSTRAP)
                break

            except Exception as err:
                logger.warning(
                    "waiting for kafka broker at %s (producer): %s",
                    KAFKA_BOOTSTRAP,
                    err,
                )
                time.sleep(2)
    return producer[backend_id]

def compute_pi(samples: int, sc) -> float:
    def inside(_):
        import random
        x = random.random()
        y = random.random()
        return 1 if x * x + y * y <= 1 else 0

    count = sc.parallelize(range(samples), numSlices=min(samples, int(os.getenv('SPARK_WORKERS_COUNT')))).map(inside).reduce(lambda a, b: a + b)
    # Monte Carlo estimate for pi
    return 4.0 * count / float(samples)

def get_consumer():
    config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "spark-worker",
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    }

    while True:
        try:
            # Create consumer
            consumer = Consumer(config)

            # Subscribe to topic
            consumer.subscribe([REQUEST_TOPIC])
            logger.info("Connected to Kafka request topic %s", REQUEST_TOPIC)

            return consumer

        except Exception as err:
            logger.warning(
                "waiting for kafka broker at %s (consumer): %s",
                KAFKA_BOOTSTRAP,
                err,
            )
            time.sleep(2)


def get_spark_context(app_name: str = "spark-worker") -> SparkContext:
    """
    Return an existing SparkContext or create one if none exists.
    """

    existing = SparkContext._active_spark_context
    if existing is not None:
        return existing

    conf = (
        SparkConf()
        .setAppName(app_name)
        .setIfMissing("spark.master", f"local[{os.getenv('SPARK_WORKERS_COUNT')}]")
    )

    return SparkContext.getOrCreate(conf)

def parse_request(value):
    try:
        req = json.loads(value.decode("utf-8"))
    except (AttributeError, TypeError, UnicodeDecodeError, ValueError):
        logger.warning("Ignoring malformed Kafka request")
        return None

    if not isinstance(req, dict):
        logger.warning("Ignoring Kafka request that is not an object")
        return None

    job_id = req.get("job_id")
    backend_id = req.get("backend")
    samples = req.get("samples")
    if (
        not isinstance(job_id, str)
        or not job_id
        or len(job_id) > 64
        or not isinstance(backend_id, str)
        or not backend_id
        or len(backend_id) > 128
        or type(samples) is not int
        or not MIN_SAMPLES <= samples <= MAX_SAMPLES
    ):
        logger.warning("Ignoring Kafka request with invalid fields")
        return None

    return req


def main():
    sc = get_spark_context()
    consumer = get_consumer()

    while True:
        msg = consumer.poll(1.0)  # timeout in seconds
        if msg is None:
            continue
        if msg.error():
            # handle/log error
            continue
        req = parse_request(msg.value())
        if req is None:
            continue

        job_id = req.get("job_id")
        backend_id = req["backend"]
        samples = req["samples"]
        logger.info("Received job %s (samples=%s)", job_id, samples)
        result_producer = get_producer(backend_id)
        started = time.time()

        try:
            logger.info("Computing pi for job %s with %s samples", job_id, samples)
            pi = compute_pi(samples, sc)
            elapsed_ms = int((time.time() - started) * 1000)

            result = {
                "job_id": job_id,
                "pi": pi,
                "samples": samples,
                "elapsed_ms": elapsed_ms,
                "computed_at": time.time(),
            }
        except Exception:
            logger.exception("Failed to process job %s", job_id)
            result = {
                "job_id": job_id,
                "error": "job processing failed",
                "computed_at": time.time(),
            }

        try:
            result_producer.produce(
                RESULT_TOPIC,
                key=backend_id.encode("utf-8"),
                value=json.dumps(result).encode("utf-8"),
            )
        except Exception:
            logger.exception("Failed to publish result for job %s", job_id)
        finally:
            result_producer.flush()


if __name__ == "__main__":
    main()
