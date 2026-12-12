"""Kafka 어댑터: 접속 설정, 요청 헤더 id, 수동 커밋. 실제 브로커 없이 confluent 객체를 흉내 낸다.

완료 발행은 outbox → Debezium 몫이라 프로듀서가 없다."""

import pytest

from runiverse_ai_server.adapters.kafka import KafkaRequestSource, consumer_config
from runiverse_ai_server.config import KafkaSettings
from runiverse_ai_server.ports import KafkaRecord

EVENT = "99999999-9999-4999-8999-999999999999"


@pytest.fixture
def settings(monkeypatch, tmp_path):
    ca = tmp_path / "kafka-ca.crt"
    ca.write_text("dummy")
    for key, value in {"KAFKA_ENV": "dev", "KAFKA_BOOTSTRAP_SERVERS": "<DB_SERVER_IP>:9092",
                       "KAFKA_PASSWORD": "secret", "KAFKA_CA_PATH": str(ca)}.items():
        monkeypatch.setenv(key, value)
    return KafkaSettings()


def test_consumer_config_matches_backend_example_and_commits_manually(settings):
    config = consumer_config(settings)

    assert {k: config[k] for k in ["bootstrap.servers", "security.protocol", "sasl.mechanism", "sasl.username",
                                   "sasl.password", "group.id"]} == {
        "bootstrap.servers": "<DB_SERVER_IP>:9092", "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-512", "sasl.username": "dev.runiverse-ai", "sasl.password": "secret",
        "group.id": "dev.runiverse-ai.record-card-music"}
    assert config["ssl.ca.location"].endswith("kafka-ca.crt")
    assert config["enable.auto.commit"] is False  # 202 이후에만 커밋
    assert config["auto.offset.reset"] == "earliest"


# ── 소비·커밋 ──────────────────────────────────────────


class FakeMessage:
    def __init__(self, offset=5, error=None, headers=None):
        self._offset = offset
        self._error = error
        self._headers = headers

    def headers(self):
        return self._headers

    def error(self):
        return self._error

    def topic(self):
        return "dev.record-card.music.requested"

    def partition(self):
        return 2

    def offset(self):
        return self._offset

    def value(self):
        return b'{"user_id": USER}'


class FakeConsumer:
    def __init__(self, messages):
        self.messages = list(messages)
        self.subscribed = None
        self.commits = []

    def subscribe(self, topics):
        self.subscribed = topics

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None

    def commit(self, offsets, asynchronous):
        self.commits.append(([(tp.topic, tp.partition, tp.offset) for tp in offsets], asynchronous))


def test_source_subscribes_and_returns_record_with_header_id():
    consumer = FakeConsumer([FakeMessage(headers=[("other", b"x"), ("id", EVENT.encode())])])
    source = KafkaRequestSource(consumer, "dev.record-card.music.requested")

    record = source.poll(1.0)

    assert consumer.subscribed == ["dev.record-card.music.requested"]
    assert record == KafkaRecord(topic="dev.record-card.music.requested", partition=2, offset=5,
                                 value=b'{"user_id": USER}', event_id=EVENT)


@pytest.mark.parametrize("headers", [None, [], [("id", b"not-a-uuid")]])
def test_source_event_id_none_without_uuid_header(headers):
    record = KafkaRequestSource(FakeConsumer([FakeMessage(headers=headers)]), "t").poll(1.0)

    assert record.event_id is None


def test_source_returns_none_when_idle():
    assert KafkaRequestSource(FakeConsumer([]), "t").poll(1.0) is None


def test_source_skips_broker_event_messages():
    consumer = FakeConsumer([FakeMessage(error="partition EOF")])

    assert KafkaRequestSource(consumer, "t").poll(1.0) is None


def test_commit_is_next_offset_and_synchronous():
    consumer = FakeConsumer([])
    record = KafkaRecord(topic="dev.record-card.music.requested", partition=2, offset=5, value=b"")

    KafkaRequestSource(consumer, "t").commit(record)

    assert consumer.commits == [([("dev.record-card.music.requested", 2, 6)], False)]


def test_source_close_leaves_group():
    consumer = FakeConsumer([])
    consumer.close = lambda: setattr(consumer, "closed", True)

    KafkaRequestSource(consumer, "t").close()

    assert consumer.closed
