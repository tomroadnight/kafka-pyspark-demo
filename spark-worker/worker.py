import json
import logging
import os
import time
from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
from confluent_kafka import TopicPartition, Consumer, Producer
from confluent_kafka.admin import AdminClient

from debug_utils import init_debugpy

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("worker")

# Initialize debugger (only active if DEBUG=1 is set)
init_debugpy(port=5690)  # Use a different port for the worker to avoid conflicts with the backend debugger

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP")
REQUEST_TOPIC = os.getenv("REQUEST_TOPIC")
RESULT_TOPIC = os.getenv("RESULT_TOPIC")

producer = None
spark = None

def get_producer():
    global producer
    if producer is None:
        while True:
            try:
                producer = Producer({
                    "bootstrap.servers": KAFKA_BOOTSTRAP,
                    "retries": 5
                })

                # Test connectivity by polling internal events
                producer.poll(0)

                logger.info("Connected to Kafka broker at %s", KAFKA_BOOTSTRAP)
                break

            except Exception as err:
                logger.warning(
                    "waiting for kafka broker at %s (producer): %s",
                    KAFKA_BOOTSTRAP,
                    err,
                )
                time.sleep(2)
    return producer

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
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    }

    while True:
        try:
            # Create consumer
            consumer = Consumer(config)

            # Subscribe to topic
            consumer.subscribe([REQUEST_TOPIC])
            logger.info("Connected to Kafka request topic %s", REQUEST_TOPIC)

            # Timestamp to reset to
            timestamp_ms = int(time.time() * 1000)

            # Fetch metadata
            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
            md = admin.list_topics(timeout=5)

            # Build timestamp lookup for each partition
            # build list of TopicPartition objects with timestamp in the offset field
            partition_ids = list(md.topics[REQUEST_TOPIC].partitions.keys())
            tps_for_time = [TopicPartition(REQUEST_TOPIC, pid, timestamp_ms) for pid in partition_ids]

            #query offsets for the given timestamp
            offsets_for_times = consumer.offsets_for_times(tps_for_time, timeout=5)

            # offsets_for_times is a list of TopicPartition objects with resolved offsets (or offset == -1)
            new_offsets = []
            for tp in offsets_for_times:
                if tp is None:
                    continue
                # tp.offset == -1 means no message at/after timestamp for that partition
                if tp.offset is not None and tp.offset >= 0:
                    new_offsets.append(TopicPartition(tp.topic, tp.partition, tp.offset))

            if new_offsets:
                consumer.commit(offsets=new_offsets, asynchronous=False)
                logger.info("Committed offsets for group %s to timestamp %s", config["group.id"], timestamp_ms)
            else:
                logger.info("No offsets found for timestamp %s; leaving offsets unchanged", timestamp_ms)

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
        # process msg.value()
        req = json.loads(msg.value().decode("utf-8"))
        job_id = req.get("job_id")
        logger.info("Received job %s: %s", job_id, req)
        try:
            samples = int(req.get("samples"))
            started = time.time()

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
            logger.info("Publishing result for job %s: %s", job_id, result)

            # synchronous produce (raises on failure)
            try:
                get_producer().produce(RESULT_TOPIC, value=json.dumps(result).encode("utf-8"))            
            except Exception:
                logger.exception("Failed to produce result for job %s", job_id)
                # fall through to send an error result below

        except Exception as e:
            logger.exception("Error processing job %s", job_id)
            error_payload = {
                "job_id": job_id,
                "error": str(e),
                "computed_at": time.time(),
            }
            try:
                get_producer().produce(RESULT_TOPIC, value=json.dumps(error_payload).encode("utf-8"))
            except Exception:
                logger.exception("Failed to produce error result for job %s", job_id)

        get_producer().flush()  # ensure message is sent before processing next job


if __name__ == "__main__":
    main()
