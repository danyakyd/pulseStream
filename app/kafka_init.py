"""Создаем топик кафки до producer startup."""

import logging
import os

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

LOG = logging.getLogger("kafka-init")


def main() -> None:
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9094")
    partitions = int(os.getenv("KAFKA_PARTITIONS", "6"))
    if partitions < 1:
        raise ValueError("KAFKA_PARTITIONS must be greater than zero")

    topic_names = [
        os.getenv("KAFKA_RAW_TOPIC", "telemetry.snapshots.v1"),
    ]

    admin = AdminClient(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "telemetry-topic-initializer",
        }
    )
    LOG.info("Creating Kafka topics via %s", bootstrap_servers)

    futures = admin.create_topics(
        [
            NewTopic(name, num_partitions=partitions, replication_factor=1)
            for name in dict.fromkeys(topic_names)
        ],
        request_timeout=30,
    )

    for topic_name, future in futures.items():
        try:
            future.result()
            LOG.info("Created topic %s (%d partitions)", topic_name, partitions)
        except KafkaException as exc:
            error = exc.args[0]
            if error.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                LOG.info("Topic %s already exists", topic_name)
                continue
            raise

    LOG.info("Kafka topics are ready.")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    main()
