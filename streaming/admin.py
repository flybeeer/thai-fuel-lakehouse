"""Create the project's topics if they are missing; never changes or deletes existing ones.

uv run python -m streaming.admin
"""

from __future__ import annotations

from typing import Any

from confluent_kafka.admin import AdminClient, NewTopic

from streaming.config import TOPICS, Topic, kafka_config


def missing_topics(existing: set[str], wanted: tuple[Topic, ...] = TOPICS) -> list[Topic]:
    return [topic for topic in wanted if topic.name not in existing]


def ensure_topics(admin: Any, wanted: tuple[Topic, ...] = TOPICS) -> list[str]:
    """Create what is missing and return the names created."""
    existing = set(admin.list_topics(timeout=30).topics)
    to_create = missing_topics(existing, wanted)
    if not to_create:
        return []
    # replication_factor=-1 takes the service default; retention is fixed on the free tier.
    futures = admin.create_topics(
        [
            NewTopic(topic.name, num_partitions=topic.partitions, replication_factor=-1)
            for topic in to_create
        ]
    )
    for future in futures.values():
        future.result()
    return [topic.name for topic in to_create]


def main() -> None:
    from dotenv import load_dotenv

    load_dotenv()
    created = ensure_topics(AdminClient(kafka_config()))
    print("created:", ", ".join(created) if created else "nothing, all topics exist")


if __name__ == "__main__":
    main()
