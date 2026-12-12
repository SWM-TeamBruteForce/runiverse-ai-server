"""MySQL에만 있는 것: input_json 보관, 시각 컬럼(UTC), 한글, outbox 행 모양."""

import json
from datetime import timezone

from conftest import MIGRATIONS, query
from runiverse_ai_server.adapters.mysql import MySQLRepository
from runiverse_ai_server.migrate import apply_migrations
from runiverse_ai_server.ports import Invocation
from test_repository_contract import BODY, EVENT, IID, TOPIC, failed_message, new_row, success_message


def make(db_conn) -> MySQLRepository:
    apply_migrations(db_conn, MIGRATIONS)
    return MySQLRepository(db_conn, TOPIC)


def test_input_json_stored_with_korean(db_conn):
    make(db_conn).insert_received(new_row(), BODY, EVENT)

    [(stored,)] = query(db_conn, "SELECT input_json FROM inference_request WHERE inference_id = %s", [IID])
    assert json.loads(stored) == json.loads(BODY)
    assert json.loads(stored)["memo"] == "회고 원문"


def test_timestamps_in_order(db_conn):
    repo = make(db_conn)
    repo.insert_received(new_row(), BODY, EVENT)
    repo.mark_uploaded(IID)
    repo.mark_invoking(IID)
    repo.mark_invoked(IID, Invocation("s3://b/o", None))
    repo.mark_completed(IID, "SUCCEEDED", "{}", None, None, success_message())

    [(created, invoked, completed, published)] = query(
        db_conn, "SELECT created_at, invoked_at, completed_at, published_at FROM inference_request")
    assert created <= invoked <= completed <= published


def test_published_at_is_utc_aware(db_conn):
    repo = make(db_conn)
    repo.insert_received(new_row(), BODY, EVENT)
    repo.enqueue(IID, failed_message())

    assert repo.get(IID).published_at.tzinfo == timezone.utc


def test_long_failure_message_fits(db_conn):
    repo = make(db_conn)
    repo.insert_received(new_row(), BODY, EVENT)
    message = "x" * 200_000  # 실패 파일 내용 전체가 message로 들어갈 수 있다

    repo.mark_completed(IID, "FAILED", None, "INFERENCE_FAILED", message, failed_message())

    assert repo.get(IID).error_message == message


def test_reconnects_after_connection_lost(db_conn, db_connect):
    apply_migrations(db_conn, MIGRATIONS)
    repo = MySQLRepository(db_connect(), TOPIC, connect=db_connect)
    repo.insert_received(new_row(), BODY, EVENT)

    repo.conn.close()  # 서버가 유휴 연결을 끊은 경우 (wait_timeout)

    assert repo.get(IID).inference_id == IID
    repo.conn.close()


def test_without_connect_function_lost_connection_raises(db_conn):
    import pymysql
    import pytest

    repo = make(db_conn)
    db_conn.close()

    with pytest.raises(pymysql.err.Error):
        repo.get(IID)


def test_uuid_ids_stored_as_sent(db_conn):
    import dataclasses

    from test_messages import CARD, USER

    repo = make(db_conn)
    row = dataclasses.replace(new_row(), user_id=USER.upper(), record_card_id=CARD.upper())
    repo.insert_received(row, BODY, EVENT)

    stored = repo.get(IID)
    assert (stored.user_id, stored.record_card_id) == (USER.upper(), CARD.upper())  # 대소문자 그대로 돌려준다


def test_outbox_row_shape_for_debezium(db_conn):
    """EventRouter: outbox_event_id → 헤더 id, aggregate_id → 키, topic → 토픽, payload → 값 (그대로)."""
    from runiverse_ai_server.messages import outbox_payload
    from test_messages import CARD

    repo = make(db_conn)
    repo.insert_received(new_row(), BODY, EVENT)
    repo.mark_completed(IID, "SUCCEEDED", "{}", None, None, success_message())

    [(event_id, key, topic, payload)] = query(
        db_conn, "SELECT outbox_event_id, aggregate_id, topic, payload FROM outbox_events")
    assert (event_id, key, topic) == (IID, CARD, TOPIC)
    assert payload == outbox_payload(success_message())  # 텍스트 컬럼 → 키 순서·공백 그대로


def test_failed_insert_leaves_no_inbox_row(db_conn):
    import pytest

    from runiverse_ai_server.ports import DuplicateOffsetError

    repo = make(db_conn)
    repo.insert_received(new_row(), BODY, EVENT)
    other_event = "77777777-7777-4777-8777-777777777777"

    with pytest.raises(DuplicateOffsetError):
        repo.insert_received(new_row(inference_id="88888888-8888-4888-8888-888888888888"), BODY, other_event)

    assert query(db_conn, "SELECT count(*) FROM inbox_events WHERE event_id = %s", [other_event]) == ((0,),)
