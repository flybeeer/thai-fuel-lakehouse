"""Topics and client settings for the Aiven for Apache Kafka free tier (ADR-007).

Every connection setting comes from the environment. Clients authenticate with the service's
client certificate (mTLS), the free tier's default; the files live outside git.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from confluent_kafka.schema_registry import SchemaRegistryClient


@dataclass(frozen=True)
class Topic:
    name: str
    partitions: int = 2  # the free tier's maximum per topic


MARKET_TICKS = Topic("market.ticks")
PUMP_PRICE_CHANGED = Topic("pump.price_changed")
AIS_MESSAGES = Topic("ais.messages")  # week 7
DEAD_LETTERS = Topic("lakehouse.dlq")

# The free tier allows five topics; one is kept spare.
TOPICS = (MARKET_TICKS, PUMP_PRICE_CHANGED, AIS_MESSAGES, DEAD_LETTERS)

CONSUMER_GROUP = "lakehouse-bronze"


def required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Set {name} in .env (see .env.example)")
    return value


def kafka_config() -> dict[str, Any]:
    """librdkafka settings shared by producers, the consumer and the admin client."""
    return {
        "bootstrap.servers": required("KAFKA_BOOTSTRAP_SERVERS"),
        "security.protocol": "SSL",
        "ssl.ca.location": required("KAFKA_SSL_CA_FILE"),
        "ssl.certificate.location": required("KAFKA_SSL_CERT_FILE"),
        "ssl.key.location": required("KAFKA_SSL_KEY_FILE"),
    }


def schema_registry() -> SchemaRegistryClient:
    return SchemaRegistryClient(
        {
            "url": required("SCHEMA_REGISTRY_URL"),
            "basic.auth.user.info": (
                f"{required('SCHEMA_REGISTRY_USER')}:{required('SCHEMA_REGISTRY_PASSWORD')}"
            ),
        }
    )
