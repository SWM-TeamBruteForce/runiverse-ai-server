"""포트별 메모리 Fake. AWS·Kafka·DB 없이 두 흐름을 테스트한다."""

from __future__ import annotations

import dataclasses
from datetime import datetime, timezone

from runiverse_ai_server.ports import (
    DuplicateEventError,
    DuplicateOffsetError,
    Invocation,
    InferenceRecord,
    InvokeError,
    KafkaRecord,
    UploadError,
)


def _now() -> datetime:
    return datetime.now(timezone.utc)


class FakeObjectStore:
    def __init__(self, bucket: str = "bucket"):
        self.bucket = bucket
        self.objects: dict[str, bytes] = {}
        self.fail_put: UploadError | None = None

    def put(self, key: str, body: bytes) -> str:
        if self.fail_put:
            raise self.fail_put
        self.objects[f"s3://{self.bucket}/{key}"] = body
        return f"s3://{self.bucket}/{key}"

    def read_text(self, uri: str) -> str | None:
        body = self.objects.get(uri)
        return None if body is None else body.decode("utf-8")


class FakeInvoker:
    def __init__(self):
        self.calls: list[tuple[str, str]] = []
        self.error: InvokeError | None = None
        self.on_call = lambda inference_id: None

    def invoke(self, input_uri: str, inference_id: str) -> Invocation:
        self.calls.append((input_uri, inference_id))
        self.on_call(inference_id)
        if self.error:
            raise self.error
        return Invocation(output_location=f"s3://bucket/async/outputs/test/{inference_id}.out",
                          failure_location=f"s3://bucket/async/failures/test/{inference_id}-error.out")


class FakeRepository:
    """상태 전이 규칙은 MySQL 구현과 같아야 한다 (test_repository_contract.py)."""

    def __init__(self):
        self.rows: dict[str, InferenceRecord] = {}
        self.input_json: dict[str, bytes] = {}
        self.inbox: dict[str, str] = {}  # event_id → inference_id
        self.outbox: list[dict] = []  # 완료 메시지 (outbox_event_id = inference_id, 쓴 순서)
        self.fail_write = False  # 트랜잭션 실패 흉내 (아무것도 남지 않는다)

    def _update(self, inference_id: str, **changes) -> None:
        self.rows[inference_id] = dataclasses.replace(self.rows[inference_id], **changes)

    def _check_write(self) -> None:
        if self.fail_write:
            raise ConnectionError("db down")

    def _outbox(self, inference_id: str, message: dict) -> None:
        if all(m["inference_id"] != inference_id for m in self.outbox):  # 이미 있으면 그대로
            self.outbox.append(message)

    def _published(self, inference_id: str) -> None:
        if inference_id in self.rows and self.rows[inference_id].published_at is None:
            self._update(inference_id, published_at=_now())

    def find_by_event(self, event_id: str) -> str | None:
        return self.inbox.get(event_id)

    def find_by_offset(self, topic: str, partition: int, offset: int) -> InferenceRecord | None:
        for row in self.rows.values():
            if (row.kafka_topic, row.kafka_partition, row.kafka_offset) == (topic, partition, offset):
                return row
        return None

    def get(self, inference_id: str) -> InferenceRecord | None:
        return self.rows.get(inference_id)

    def get_input_json(self, inference_id: str) -> str | None:
        body = self.input_json.get(inference_id)
        return None if body is None else body.decode("utf-8")

    def list_pending(self, limit: int) -> list[InferenceRecord]:
        rows = [r for r in self.rows.values() if r.published_at is None and (
            r.status in ("INVOKING", "INVOKED", "SUCCEEDED") or (r.status == "FAILED" and r.failed_stage == "INFERENCE"))]
        return sorted(rows, key=lambda r: r.invoked_at)[:limit]

    def insert_received(self, record: InferenceRecord, input_json: bytes, event_id: str) -> None:
        self._check_write()
        if event_id in self.inbox:
            raise DuplicateEventError(event_id)
        if self.find_by_offset(record.kafka_topic, record.kafka_partition, record.kafka_offset):
            raise DuplicateOffsetError(record.kafka_offset)
        self.inbox[event_id] = record.inference_id
        self.rows[record.inference_id] = record
        self.input_json[record.inference_id] = input_json

    def record_invalid(self, event_id: str | None, record: KafkaRecord, message: dict) -> None:
        self._check_write()
        if event_id is not None:
            if event_id in self.inbox:
                raise DuplicateEventError(event_id)
            self.inbox[event_id] = message["inference_id"]
        self._outbox(message["inference_id"], message)

    def mark_uploaded(self, inference_id: str) -> None:
        self._update(inference_id, status="UPLOADED")

    def mark_invoking(self, inference_id: str) -> None:
        self._update(inference_id, status="INVOKING", invoked_at=_now())

    def mark_invoked(self, inference_id: str, invocation: Invocation) -> None:
        if self.rows[inference_id].status == "INVOKING":  # 완료가 먼저 기록됐으면 되돌리지 않는다
            self._update(inference_id, status="INVOKED", output_location=invocation.output_location,
                         failure_location=invocation.failure_location, invoke_http_status=202)

    def mark_invoke_failed(self, inference_id: str, error: UploadError | InvokeError, message: dict) -> None:
        self._check_write()
        self._update(inference_id, status="FAILED", failed_stage="INVOKE",
                     invoke_http_status=getattr(error, "http_status", None),
                     invoke_error_code=error.error_code, invoke_message=error.message)
        self._outbox(inference_id, message)
        self._published(inference_id)

    def mark_completed(self, inference_id: str, status: str, result_json: str | None,
                       error_code: str | None, error_message: str | None, message: dict) -> None:
        self._check_write()
        self._update(inference_id, status=status, failed_stage=None if status == "SUCCEEDED" else "INFERENCE",
                     result_json=result_json, error_code=error_code, error_message=error_message)
        self._outbox(inference_id, message)
        self._published(inference_id)

    def enqueue(self, inference_id: str, message: dict) -> None:
        self._check_write()
        self._outbox(inference_id, message)
        self._published(inference_id)
