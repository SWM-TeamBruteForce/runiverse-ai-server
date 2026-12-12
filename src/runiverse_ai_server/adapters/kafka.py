"""Kafka 어댑터 (confluent-kafka). 요청 소비만 한다 — 완료는 outbox → Debezium이 발행한다. 커밋은 수동이다."""

from __future__ import annotations

from typing import Any

from ..config import KafkaSettings
from ..log import log_event
from ..messages import event_id
from ..ports import KafkaRecord


def _common(settings: KafkaSettings) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": settings.kafka_username,
        "sasl.password": settings.kafka_password.get_secret_value(),
        "ssl.ca.location": str(settings.kafka_ca_path),
    }


def consumer_config(settings: KafkaSettings) -> dict[str, Any]:
    return {
        **_common(settings),
        "group.id": settings.kafka_group_id,
        "enable.auto.commit": False,  # 202(또는 실패 outbox 기록) 이후 commit()으로만 커밋
        "auto.offset.reset": "earliest",  # 커밋 기록이 없을 때 쌓인 요청부터 읽는다
    }


def _header(headers: list[tuple[str, bytes]] | None, name: str) -> bytes | None:
    for key, value in headers or []:
        if key == name:
            return value
    return None


class KafkaRequestSource:
    """요청 토픽 소비. 처리 끝난 메시지만 commit()으로 커밋한다."""

    def __init__(self, consumer: Any, topic: str):
        self.consumer = consumer
        self.consumer.subscribe([topic])

    def poll(self, timeout: float) -> KafkaRecord | None:
        msg = self.consumer.poll(timeout)
        if msg is None:
            return None
        if msg.error():  # 브로커 이벤트·오류 (인증 실패 등). 본문이 없다
            log_event("kafka", "consumer_error", level="ERROR", error=str(msg.error()))
            return None
        return KafkaRecord(topic=msg.topic(), partition=msg.partition(), offset=msg.offset(), value=msg.value(),
                           event_id=event_id(_header(msg.headers(), "id")))

    def commit(self, record: KafkaRecord) -> None:
        from confluent_kafka import TopicPartition

        # 커밋 값 = 다음에 읽을 위치
        self.consumer.commit(offsets=[TopicPartition(record.topic, record.partition, record.offset + 1)],
                             asynchronous=False)

    def close(self) -> None:
        """그룹에서 바로 빠진다 (다음 실행이 곧바로 파티션을 배정받음)."""
        self.consumer.close()
