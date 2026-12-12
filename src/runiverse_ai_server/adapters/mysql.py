"""InferenceRepository의 MySQL 8.4 구현 (PyMySQL). 문장 하나 = 트랜잭션 하나 (autocommit).
상태 변경 + inbox·outbox 쓰기는 _transaction()으로 묶는다.

- 연결은 스레드끼리 나눠 쓰지 않는다 → 워커마다 connect()로 하나씩 만든다
- 시각은 UTC: 연결마다 time_zone = '+00:00', 읽을 때 UTC tzinfo를 붙인다
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Callable, Iterator

import pymysql

from ..config import DbSettings
from ..log import log_event
from ..messages import outbox_key, outbox_payload
from ..ports import (
    DuplicateEventError,
    DuplicateOffsetError,
    InferenceRecord,
    Invocation,
    InvokeError,
    KafkaRecord,
    UploadError,
)

_DUPLICATE_ENTRY = 1062
_FIELDS = (
    "inference_id", "user_id", "record_card_id", "status", "endpoint_name", "input_s3_key",
    "kafka_topic", "kafka_partition", "kafka_offset", "failed_stage", "output_location", "failure_location",
    "invoke_http_status", "invoke_error_code", "invoke_message", "result_json", "error_code", "error_message",
    "invoked_at", "published_at",
)
_COLUMNS = ", ".join(_FIELDS)


def connect_params(*, host: str, port: int, user: str, password: str, database: str) -> dict[str, Any]:
    return {"host": host, "port": port, "user": user, "password": password, "database": database,
            "charset": "utf8mb4", "autocommit": True, "connect_timeout": 10,
            "init_command": "SET time_zone = '+00:00'"}


def connect(settings: DbSettings) -> pymysql.connections.Connection:
    return pymysql.connect(**connect_params(host=settings.db_host, port=settings.db_port, user=settings.db_user,
                                            password=settings.db_password.get_secret_value(),
                                            database=settings.db_name))


def _utc(value: datetime | None) -> datetime | None:
    return None if value is None else value.replace(tzinfo=timezone.utc)


class MySQLRepository:
    def __init__(self, conn: Any, completion_topic: str, connect: Callable[[], Any] | None = None):
        """completion_topic: outbox 행의 topic (Debezium이 이 값으로 보낸다).
        connect: 연결이 끊겼을 때 새 연결을 만드는 함수 (없으면 다시 연결하지 않는다)."""
        self.conn = conn
        self.completion_topic = completion_topic
        self._connect = connect

    def _cursor(self):
        # 유휴 연결은 서버가 끊는다 (wait_timeout, 기본 8시간) → 쓰기 전에 확인하고 새로 연결
        # (PyMySQL 1.2부터 ping(reconnect=True)는 폐기 예정이라 직접 새 연결을 만든다)
        try:
            if not self.conn.open:
                raise pymysql.err.InterfaceError("연결이 닫혀 있음")
            self.conn.ping(reconnect=False)
        except pymysql.err.Error:
            if self._connect is None:
                raise
            log_event("db", "reconnect", level="WARNING")
            self.conn = self._connect()
        return self.conn.cursor()

    @contextmanager
    def _transaction(self) -> Iterator[Any]:
        cur = self._cursor()
        try:
            self.conn.begin()
            yield cur
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def _outbox(self, cur: Any, inference_id: str, message: dict[str, Any]) -> None:
        """완료 1건 = outbox 행 1개 (outbox_event_id = inference_id → Kafka 헤더 id).
        이미 있으면 아무것도 바꾸지 않는다 (binlog에 남지 않아 다시 발행되지 않는다)."""
        cur.execute(
            "INSERT INTO outbox_events (outbox_event_id, aggregate_id, topic, payload) VALUES (%s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE outbox_event_id = outbox_event_id",
            [inference_id, outbox_key(message), self.completion_topic, outbox_payload(message)])

    @staticmethod
    def _published(cur: Any, inference_id: str) -> None:
        cur.execute("UPDATE inference_request SET published_at = CURRENT_TIMESTAMP(6) "
                    "WHERE inference_id = %s AND published_at IS NULL", [inference_id])

    def _execute(self, sql: str, params: list) -> Any:
        with self._cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()

    @staticmethod
    def _record(row: tuple) -> InferenceRecord:
        values = dict(zip(_FIELDS, row))
        values["invoked_at"] = _utc(values["invoked_at"])
        values["published_at"] = _utc(values["published_at"])
        return InferenceRecord(**values)

    def _one(self, where: str, params: list) -> InferenceRecord | None:
        row = self._execute(f"SELECT {_COLUMNS} FROM inference_request WHERE {where}", params)
        return None if row is None else self._record(row)

    def _update(self, inference_id: str, assignments: str, params: list, condition: str = "") -> None:
        self._execute(f"UPDATE inference_request SET {assignments} WHERE inference_id = %s {condition}",
                      [*params, inference_id])

    def find_by_event(self, event_id: str) -> str | None:
        row = self._execute("SELECT inference_id FROM inbox_events WHERE event_id = %s", [event_id])
        return None if row is None else row[0]

    def find_by_offset(self, topic: str, partition: int, offset: int) -> InferenceRecord | None:
        return self._one("kafka_topic = %s AND kafka_partition = %s AND kafka_offset = %s",
                         [topic, partition, offset])

    def get(self, inference_id: str) -> InferenceRecord | None:
        try:
            uuid.UUID(inference_id)
        except ValueError:  # 다른 시스템의 ID 등 → 없음
            return None
        return self._one("inference_id = %s", [inference_id])

    def get_input_json(self, inference_id: str) -> str | None:
        try:
            uuid.UUID(inference_id)
        except ValueError:
            return None
        row = self._execute("SELECT input_json FROM inference_request WHERE inference_id = %s", [inference_id])
        return None if row is None else row[0]

    def list_pending(self, limit: int) -> list[InferenceRecord]:
        with self._cursor() as cur:
            cur.execute(
                f"SELECT {_COLUMNS} FROM inference_request WHERE published_at IS NULL AND ("
                "status IN ('INVOKING', 'INVOKED', 'SUCCEEDED') OR (status = 'FAILED' AND failed_stage = 'INFERENCE')) "
                "ORDER BY invoked_at LIMIT %s", [limit])
            return [self._record(row) for row in cur.fetchall()]

    def insert_received(self, record: InferenceRecord, input_json: bytes, event_id: str) -> None:
        try:
            with self._transaction() as cur:
                self._inbox(cur, event_id, record.inference_id, record.kafka_topic, record.kafka_partition,
                            record.kafka_offset)
                try:
                    cur.execute(
                        "INSERT INTO inference_request (inference_id, user_id, record_card_id, status, "
                        "endpoint_name, input_json, input_s3_key, kafka_topic, kafka_partition, kafka_offset) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                        [record.inference_id, record.user_id, record.record_card_id, record.status,
                         record.endpoint_name, input_json.decode("utf-8"), record.input_s3_key,
                         record.kafka_topic, record.kafka_partition, record.kafka_offset],
                    )
                except pymysql.err.IntegrityError as exc:
                    if exc.args and exc.args[0] == _DUPLICATE_ENTRY:
                        raise _Duplicate("request") from exc
                    raise
        except _Duplicate as dup:
            raise (DuplicateEventError(event_id) if dup.table == "inbox"
                   else DuplicateOffsetError(record.kafka_offset)) from dup.__cause__

    def record_invalid(self, event_id: str | None, record: KafkaRecord, message: dict[str, Any]) -> None:
        inference_id = message["inference_id"]
        try:
            with self._transaction() as cur:
                if event_id is not None:
                    self._inbox(cur, event_id, inference_id, record.topic, record.partition, record.offset)
                self._outbox(cur, inference_id, message)
        except _Duplicate as dup:
            raise DuplicateEventError(event_id) from dup.__cause__

    @staticmethod
    def _inbox(cur: Any, event_id: str, inference_id: str, topic: str, partition: int, offset: int) -> None:
        try:
            cur.execute("INSERT INTO inbox_events (event_id, inference_id, kafka_topic, kafka_partition, kafka_offset) "
                        "VALUES (%s, %s, %s, %s, %s)", [event_id, inference_id, topic, partition, offset])
        except pymysql.err.IntegrityError as exc:
            if exc.args and exc.args[0] == _DUPLICATE_ENTRY:
                raise _Duplicate("inbox") from exc
            raise

    def mark_uploaded(self, inference_id: str) -> None:
        self._update(inference_id, "status = 'UPLOADED'", [])

    def mark_invoking(self, inference_id: str) -> None:
        self._update(inference_id, "status = 'INVOKING', invoked_at = CURRENT_TIMESTAMP(6)", [])

    def mark_invoked(self, inference_id: str, invocation: Invocation) -> None:
        self._update(inference_id,
                     "status = 'INVOKED', output_location = %s, failure_location = %s, invoke_http_status = 202",
                     [invocation.output_location, invocation.failure_location],
                     "AND status = 'INVOKING'")  # 완료가 먼저 기록됐으면 되돌리지 않는다

    def mark_invoke_failed(self, inference_id: str, error: UploadError | InvokeError,
                           message: dict[str, Any]) -> None:
        with self._transaction() as cur:
            cur.execute("UPDATE inference_request SET status = 'FAILED', failed_stage = 'INVOKE', "
                        "invoke_http_status = %s, invoke_error_code = %s, invoke_message = %s, "
                        "completed_at = CURRENT_TIMESTAMP(6) WHERE inference_id = %s",
                        [getattr(error, "http_status", None), error.error_code, error.message, inference_id])
            self._outbox(cur, inference_id, message)
            self._published(cur, inference_id)

    def mark_completed(self, inference_id: str, status: str, result_json: str | None,
                       error_code: str | None, error_message: str | None, message: dict[str, Any]) -> None:
        with self._transaction() as cur:
            cur.execute("UPDATE inference_request SET status = %s, failed_stage = %s, result_json = %s, "
                        "error_code = %s, error_message = %s, completed_at = CURRENT_TIMESTAMP(6) "
                        "WHERE inference_id = %s",
                        [status, None if status == "SUCCEEDED" else "INFERENCE", result_json, error_code,
                         error_message, inference_id])
            self._outbox(cur, inference_id, message)
            self._published(cur, inference_id)

    def enqueue(self, inference_id: str, message: dict[str, Any]) -> None:
        with self._transaction() as cur:
            self._outbox(cur, inference_id, message)
            self._published(cur, inference_id)


class _Duplicate(Exception):
    """트랜잭션 안에서 난 UNIQUE 위반 (어느 테이블인지). 롤백 뒤 포트 예외로 바꾼다."""

    def __init__(self, table: str):
        super().__init__(table)
        self.table = table
