"""흐름 ①: Kafka 요청 1건 → S3 업로드 → InvokeEndpointAsync (설계 4.1).

- inbox: 요청 헤더 id(백엔드 outbox_event_id)로 같은 요청을 거른다. 같은 offset 재수신도, 백엔드 쪽 재발행(offset이
  다름)도 같은 id라 한 행으로 모인다 → 받은 행의 상태로 이어서 처리하거나 건너뛴다
- 실패 완료는 상태 기록과 같은 트랜잭션으로 outbox에 쓴다 (직접 발행하지 않는다)

handle()이 정상 반환하면 호출한 쪽이 오프셋을 커밋한다. 예외(DB 실패)면 커밋하지 않는다.
"""

from __future__ import annotations

import uuid
from typing import Callable

from . import messages
from .log import log_event
from .ports import (
    AsyncInvoker,
    InferenceRecord,
    InferenceRepository,
    InvokeError,
    KafkaRecord,
    ObjectStore,
    UploadError,
)

STAGE = "request"


class RequestFlow:
    def __init__(self, *, store: ObjectStore, invoker: AsyncInvoker,
                 repo: InferenceRepository, input_prefix: str, endpoint_name: str,
                 new_id: Callable[[], str] = lambda: str(uuid.uuid4())):
        self.store = store
        self.invoker = invoker
        self.repo = repo
        self.input_prefix = input_prefix
        self.endpoint_name = endpoint_name
        self.new_id = new_id

    def handle(self, record: KafkaRecord) -> None:
        kafka = {"kafka_topic": record.topic, "kafka_partition": record.partition, "kafka_offset": record.offset}
        parsed = messages.parse_request(record.value)
        if isinstance(parsed, messages.ParsedRequest) and record.event_id is None:
            parsed = messages.InvalidMessage(record_card_id=parsed.record_card_id,
                                             reason="헤더 id가 없거나 UUID 문자열이 아닙니다")
        if isinstance(parsed, messages.InvalidMessage):
            self._invalid(record, parsed, kafka)
            return

        existing = self.repo.find_by_event(record.event_id)
        if existing is None:
            inference_id = self.new_id()
            row = InferenceRecord(
                inference_id=inference_id, user_id=parsed.user_id, record_card_id=parsed.record_card_id,
                status="RECEIVED", endpoint_name=self.endpoint_name,
                input_s3_key=messages.input_key(self.input_prefix, parsed.record_card_id, inference_id), **kafka,
            )
            self.repo.insert_received(row, parsed.body, record.event_id)
            log_event(STAGE, "received", inference_id=row.inference_id, record_card_id=row.record_card_id,
                      event_id=record.event_id, **kafka)
        else:
            row = self.repo.get(existing)
            if row is None:  # 같은 id를 메시지 오류로 이미 끝냈다 (요청 행 없음)
                log_event(STAGE, "redelivered_skip", inference_id=existing, event_id=record.event_id, **kafka)
                return
            if not self._resume(row, parsed.body):
                return

        self._upload_and_invoke(row, parsed.body)

    def _invalid(self, record: KafkaRecord, parsed: messages.InvalidMessage, kafka: dict) -> None:
        inference_id = messages.invalid_message_id(record.topic, record.partition, record.offset)
        if record.event_id is not None and self.repo.find_by_event(record.event_id) is not None:
            log_event(STAGE, "redelivered_skip", inference_id=inference_id, event_id=record.event_id, **kafka)
            return
        log_event(STAGE, "invalid_message", inference_id=inference_id, record_card_id=parsed.record_card_id,
                  level="WARNING", reason=parsed.reason, event_id=record.event_id, **kafka)
        self.repo.record_invalid(record.event_id, record, messages.invalid_message(
            parsed, inference_id, photo_ids=messages.photo_image_ids(record.value)))
        log_event(STAGE, "outboxed", inference_id=inference_id, record_card_id=parsed.record_card_id,
                  status="FAILED", failed_stage="INVOKE")

    def _resume(self, row: InferenceRecord, body: bytes) -> bool:
        """같은 요청 재수신 (같은 헤더 id). True면 업로드부터 이어서 처리한다."""
        ids = {"inference_id": row.inference_id, "record_card_id": row.record_card_id}
        if row.status in ("RECEIVED", "UPLOADED"):
            log_event(STAGE, "redelivered_resume", status=row.status, **ids)
            return True
        if row.status == "FAILED" and row.failed_stage == "INVOKE" and row.published_at is None:
            # outbox 도입 전에 발행하지 못한 행
            log_event(STAGE, "redelivered_republish", **ids)
            self.repo.enqueue(row.inference_id, messages.invoke_failed(
                row.inference_id, row.record_card_id, row.invoke_http_status, row.invoke_error_code,
                row.invoke_message, photo_ids=messages.photo_image_ids(body)))
            return False
        # INVOKING: 호출됐는지 모른다 → 다시 부르지 않고 알림 또는 무응답 점검(설계 4.3)에 맡긴다
        log_event(STAGE, "redelivered_skip", status=row.status, **ids)
        return False

    def _upload_and_invoke(self, row: InferenceRecord, body: bytes) -> None:
        ids = {"inference_id": row.inference_id, "record_card_id": row.record_card_id}
        try:
            input_uri = self.store.put(row.input_s3_key, body)
            self.repo.mark_uploaded(row.inference_id)
            log_event(STAGE, "uploaded", input_s3_key=row.input_s3_key, **ids)
            # 호출 직후 죽으면 202를 기록하지 못한다 → 먼저 남겨서 재시작 후 다시 호출하지 않게 한다 (많아야 1번)
            self.repo.mark_invoking(row.inference_id)
            invocation = self.invoker.invoke(input_uri, row.inference_id)
        except (UploadError, InvokeError) as error:
            http_status = getattr(error, "http_status", None)
            log_event(STAGE, "invoke_failed", level="ERROR", http_status=http_status,
                      error_code=error.error_code, error_message=error.message, **ids)
            self.repo.mark_invoke_failed(row.inference_id, error, messages.invoke_failed(
                row.inference_id, row.record_card_id, http_status, error.error_code, error.message,
                photo_ids=messages.photo_image_ids(body)))
            log_event(STAGE, "outboxed", status="FAILED", failed_stage="INVOKE", **ids)
            return

        self.repo.mark_invoked(row.inference_id, invocation)
        log_event(STAGE, "invoked", output_location=invocation.output_location,
                  failure_location=invocation.failure_location, **ids)
