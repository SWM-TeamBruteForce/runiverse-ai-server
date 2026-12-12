"""InferenceRepository 계약: Fake와 MySQL이 똑같이 동작해야 한다."""

import json

import pytest

from conftest import MIGRATIONS
from fakes import FakeRepository
from test_messages import CARD, USER
from runiverse_ai_server.messages import invoke_failed, succeeded
from runiverse_ai_server.ports import (
    DuplicateEventError,
    DuplicateOffsetError,
    InferenceRecord,
    Invocation,
    InvokeError,
    KafkaRecord,
    UploadError,
)

IID = "33333333-3333-4333-8333-333333333333"
OTHER = "44444444-4444-4444-8444-444444444444"
BODY = json.dumps({"user_id": USER, "record_card_id": CARD, "memo": "회고 원문"}, ensure_ascii=False).encode()
EVENT = "55555555-5555-4555-8555-555555555555"
TOPIC = "dev.record-card.music.generated"


@pytest.fixture(params=["fake", "mysql"])
def repo(request):
    if request.param == "fake":
        return FakeRepository()
    from runiverse_ai_server.adapters.mysql import MySQLRepository
    from runiverse_ai_server.migrate import apply_migrations

    conn = request.getfixturevalue("db_conn")
    apply_migrations(conn, MIGRATIONS)
    return MySQLRepository(conn, TOPIC)


def outbox(repo) -> list[dict]:
    """outbox에 쓴 완료 메시지 (쓴 순서)."""
    if isinstance(repo, FakeRepository):
        return repo.outbox
    with repo.conn.cursor() as cur:
        cur.execute("SELECT payload FROM outbox_events ORDER BY created_at, outbox_event_id")
        return [json.loads(payload) for (payload,) in cur.fetchall()]


def failed_message(inference_id=IID):
    return invoke_failed(inference_id, CARD, 503, "ServiceUnavailable", "busy", photo_ids=[])


def success_message(inference_id=IID):
    return succeeded(inference_id, CARD, json.dumps(
        {"base_music": {"s3_key": "k", "duration_seconds": 30.0}, "photo_music": []}))


def new_row(inference_id=IID, offset=7):
    return InferenceRecord(inference_id=inference_id, user_id=USER, record_card_id=CARD, status="RECEIVED",
                           endpoint_name="ep", input_s3_key=f"async/inputs/local/{CARD}/{inference_id}.json",
                           kafka_topic="dev.record-card.music.requested", kafka_partition=0, kafka_offset=offset)


@pytest.fixture
def received(repo):
    repo.insert_received(new_row(), BODY, EVENT)
    return repo


def invoked(repo):
    repo.mark_uploaded(IID)
    repo.mark_invoking(IID)
    repo.mark_invoked(IID, Invocation("s3://b/out/x.out", "s3://b/fail/x-error.out"))


def test_insert_and_get(received):
    assert received.get(IID) == new_row()


def test_get_input_json(received):
    assert json.loads(received.get_input_json(IID)) == json.loads(BODY)
    assert received.get_input_json(OTHER) is None


def test_find_by_offset(received):
    assert received.find_by_offset("dev.record-card.music.requested", 0, 7) == new_row()
    assert received.find_by_offset("dev.record-card.music.requested", 0, 8) is None
    assert received.find_by_offset("dev.record-card.music.requested", 1, 7) is None


def test_duplicate_offset_rejected(received):
    with pytest.raises(DuplicateOffsetError):
        received.insert_received(new_row(inference_id=OTHER), BODY, "66666666-6666-4666-8666-666666666666")

    assert received.find_by_event("66666666-6666-4666-8666-666666666666") is None  # inbox도 남지 않는다


def test_inbox_maps_event_to_inference(received):
    assert received.find_by_event(EVENT) == IID
    assert received.find_by_event("66666666-6666-4666-8666-666666666666") is None


def test_duplicate_event_rejected_without_new_row(received):
    with pytest.raises(DuplicateEventError):
        received.insert_received(new_row(inference_id=OTHER, offset=9), BODY, EVENT)

    assert received.get(OTHER) is None


def test_record_invalid_writes_inbox_and_completion_once(repo):
    record = KafkaRecord(topic="dev.record-card.music.requested", partition=0, offset=3, value=b"x")
    message = failed_message(OTHER)

    repo.record_invalid(EVENT, record, message)
    repo.record_invalid(None, record, message)  # 헤더 없는 같은 메시지 → 같은 ID → 그대로

    assert repo.find_by_event(EVENT) == OTHER
    assert repo.get(OTHER) is None
    assert outbox(repo) == [message]


def test_record_invalid_duplicate_event_rejected(repo):
    record = KafkaRecord(topic="dev.record-card.music.requested", partition=0, offset=3, value=b"x")
    repo.record_invalid(EVENT, record, failed_message(OTHER))

    with pytest.raises(DuplicateEventError):
        repo.record_invalid(EVENT, record, failed_message(OTHER))


@pytest.mark.parametrize("inference_id", [OTHER, "not-a-uuid"])
def test_get_unknown(received, inference_id):
    assert received.get(inference_id) is None


def test_transitions_to_invoked(received):
    invoked(received)

    row = received.get(IID)
    assert (row.status, row.output_location, row.failure_location, row.invoke_http_status) == \
        ("INVOKED", "s3://b/out/x.out", "s3://b/fail/x-error.out", 202)


def test_invoked_does_not_overwrite_completion(received):
    received.mark_uploaded(IID)
    received.mark_invoking(IID)
    received.mark_completed(IID, "SUCCEEDED", "{}", None, None, success_message())

    received.mark_invoked(IID, Invocation("s3://b/out/x.out", None))

    assert received.get(IID).status == "SUCCEEDED"


@pytest.mark.parametrize("error, http_status", [(InvokeError(503, "ServiceUnavailable", "busy"), 503),
                                                (UploadError("AccessDenied", "denied"), None)])
def test_invoke_failed(received, error, http_status):
    received.mark_invoke_failed(IID, error, failed_message())

    row = received.get(IID)
    assert (row.status, row.failed_stage, row.invoke_http_status, row.invoke_error_code, row.invoke_message) == \
        ("FAILED", "INVOKE", http_status, error.error_code, error.message)
    assert row.published_at is not None
    assert outbox(received) == [failed_message()]


def test_completed_success(received):
    invoked(received)
    result = json.dumps({"status": "SUCCEEDED", "base_music": {"s3_key": "k", "duration_seconds": 30.04}})

    received.mark_completed(IID, "SUCCEEDED", result, None, None, success_message())

    row = received.get(IID)
    assert (row.status, row.failed_stage, row.error_code) == ("SUCCEEDED", None, None)
    assert row.published_at is not None
    assert outbox(received) == [success_message()]
    assert json.loads(row.result_json) == json.loads(result)  # JSON 컬럼은 키 순서·공백을 정리한다


def test_completed_failure_without_json(received):
    invoked(received)

    received.mark_completed(IID, "FAILED", None, "INFERENCE_FAILED", "Received server error (500)", failed_message())

    row = received.get(IID)
    assert (row.status, row.failed_stage, row.result_json, row.error_code, row.error_message) == \
        ("FAILED", "INFERENCE", None, "INFERENCE_FAILED", "Received server error (500)")


def test_enqueue_keeps_first_time_and_one_completion(received):
    received.enqueue(IID, failed_message())
    first = received.get(IID).published_at

    received.enqueue(IID, failed_message())

    assert first is not None
    assert received.get(IID).published_at == first
    assert outbox(received) == [failed_message()]


def test_invoking_records_invoked_at_utc(received):
    from datetime import timezone

    received.mark_uploaded(IID)
    received.mark_invoking(IID)

    assert received.get(IID).invoked_at.tzinfo == timezone.utc


def test_list_pending_returns_only_rows_awaiting_completion(repo):
    ids = {name: f"{n:08d}-0000-4000-8000-000000000000" for n, name in enumerate(
        ["received", "invoking", "invoked", "succeeded_unpublished", "succeeded_published",
         "invoke_failed", "inference_failed_unpublished"])}
    for offset, (name, iid) in enumerate(ids.items()):
        repo.insert_received(new_row(inference_id=iid, offset=offset), BODY, iid)
        if name == "received":
            continue
        repo.mark_uploaded(iid)
        if name == "invoke_failed":
            repo.mark_invoke_failed(iid, InvokeError(400, "ValidationError", "x"), failed_message(iid))
            continue
        repo.mark_invoking(iid)
        if name == "invoking":
            continue
        repo.mark_invoked(iid, Invocation("s3://b/o", "s3://b/f"))
        if name == "succeeded_published":
            repo.mark_completed(iid, "SUCCEEDED", "{}", None, None, success_message(iid))
        if name in ("succeeded_unpublished", "inference_failed_unpublished"):  # outbox 도입 전 행
            status = "SUCCEEDED" if name.startswith("succeeded") else "FAILED"
            _legacy_completed(repo, iid, status)

    pending = {row.inference_id for row in repo.list_pending(limit=100)}

    # 요청 흐름이 맡는 행(RECEIVED, INVOKE 실패)과 outbox에 쓴 행은 제외
    assert pending == {ids["invoking"], ids["invoked"], ids["succeeded_unpublished"],
                       ids["inference_failed_unpublished"]}


def test_list_pending_respects_limit(repo):
    for n in range(3):
        iid = f"{n:08d}-1111-4111-8111-111111111111"
        repo.insert_received(new_row(inference_id=iid, offset=100 + n), BODY, iid)
        repo.mark_uploaded(iid)
        repo.mark_invoking(iid)

    assert len(repo.list_pending(limit=2)) == 2


def _legacy_completed(repo, iid, status):
    """outbox 도입 전: 결과만 저장하고 발행하지 못한 행 (published_at 없음)."""
    failed_stage = None if status == "SUCCEEDED" else "INFERENCE"
    if isinstance(repo, FakeRepository):
        repo._update(iid, status=status, failed_stage=failed_stage)
        return
    with repo.conn.cursor() as cur:
        cur.execute("UPDATE inference_request SET status = %s, failed_stage = %s WHERE inference_id = %s",
                    [status, failed_stage, iid])
