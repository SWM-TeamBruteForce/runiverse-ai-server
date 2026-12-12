"""흐름 ①: Kafka 요청 → S3 업로드 → InvokeEndpointAsync (설계 4.1)."""

import dataclasses
import json

import pytest

from fakes import FakeInvoker, FakeObjectStore, FakeRepository
from test_messages import CARD, PHOTO, USER
from runiverse_ai_server.messages import INVALID_MESSAGE, invalid_message_id
from runiverse_ai_server.ports import InvokeError, KafkaRecord, UploadError
from runiverse_ai_server.request_flow import RequestFlow

TOPIC = "dev.record-card.music.requested"
IID = "11111111-1111-4111-8111-111111111111"
EVENT = "22222222-2222-4222-8222-222222222222"  # 요청 헤더 id (백엔드 outbox_event_id)
BODY = json.dumps({"user_id": USER, "record_card_id": CARD, "memo": "회고 원문", "activity_type": "RACE",
                   "running_summary": {}, "photos": []}, ensure_ascii=False).encode("utf-8")


@pytest.fixture
def deps():
    return {"store": FakeObjectStore(), "invoker": FakeInvoker(), "repo": FakeRepository()}


@pytest.fixture
def flow(deps):
    return RequestFlow(**deps, input_prefix="async/inputs/local", endpoint_name="ep", new_id=lambda: IID)


def record(value=BODY, offset=7, event_id=EVENT):
    return KafkaRecord(topic=TOPIC, partition=0, offset=offset, value=value, event_id=event_id)


def test_success_uploads_raw_body_and_invokes(flow, deps):
    flow.handle(record())

    key = f"async/inputs/local/{CARD}/{IID}.json"
    assert deps["store"].objects == {f"s3://bucket/{key}": BODY}
    assert deps["invoker"].calls == [(f"s3://bucket/{key}", IID)]
    row = deps["repo"].get(IID)
    assert (row.status, row.input_s3_key, row.invoke_http_status) == ("INVOKED", key, 202)
    assert row.output_location.endswith(f"{IID}.out")
    assert (row.user_id, row.record_card_id, row.endpoint_name) == (USER, CARD, "ep")
    assert (row.kafka_topic, row.kafka_partition, row.kafka_offset) == (TOPIC, 0, 7)
    assert deps["repo"].input_json[IID] == BODY
    assert deps["repo"].inbox == {EVENT: IID}
    assert deps["repo"].outbox == []  # 202는 완료가 아니다


def test_invalid_message_outboxes_failure_without_request_row_or_invoke(flow, deps):
    flow.handle(record(json.dumps({"record_card_id": CARD}).encode()))

    [msg] = deps["repo"].outbox
    assert (msg["inference_id"], msg["record_card_id"], msg["invoke"]["error_code"]) == \
        (invalid_message_id(TOPIC, 0, 7), CARD, INVALID_MESSAGE)
    assert msg["inference_id"] != IID  # 정상 요청용 ID 생성기를 쓰지 않는다
    assert deps["repo"].rows == {}
    assert deps["invoker"].calls == []


def test_invalid_message_result_lists_request_photo_ids(flow, deps):
    flow.handle(record(json.dumps({"record_card_id": CARD, "photos": [{"record_card_image_id": PHOTO}]}).encode()))

    [msg] = deps["repo"].outbox
    assert msg["result"]["photo_music"] == [{"record_card_image_id": PHOTO, "s3_key": None, "duration_seconds": None}]
    assert msg["result"]["error"]["code"] == INVALID_MESSAGE


def test_invalid_message_redelivery_writes_one_completion(flow, deps):
    flow.handle(record(b"not json"))
    flow.handle(record(b"not json"))

    [msg] = deps["repo"].outbox
    assert msg["inference_id"] == invalid_message_id(TOPIC, 0, 7)
    assert deps["repo"].inbox == {EVENT: msg["inference_id"]}


def test_invalid_message_without_header_redelivery_keeps_same_inference_id(flow, deps):
    flow.handle(record(b"not json", event_id=None))
    flow.handle(record(b"not json", event_id=None))

    [msg] = deps["repo"].outbox  # 같은 위치 → 같은 ID → outbox에 한 번
    assert msg["inference_id"] == invalid_message_id(TOPIC, 0, 7)
    assert deps["repo"].inbox == {}


def test_missing_header_id_is_invalid_message(flow, deps):
    flow.handle(record(event_id=None))

    [msg] = deps["repo"].outbox
    assert (msg["record_card_id"], msg["invoke"]["error_code"]) == (CARD, INVALID_MESSAGE)
    assert "헤더 id" in msg["invoke"]["message"]
    assert deps["repo"].rows == {}
    assert deps["invoker"].calls == []


@pytest.mark.parametrize("error", [InvokeError(400, "ValidationError", "Endpoint ep not found"),
                                   InvokeError(None, "ReadTimeoutError", "timeout")])
def test_invoke_failure_is_saved_with_completion(flow, deps, error):
    deps["invoker"].error = error

    flow.handle(record())

    [msg] = deps["repo"].outbox
    assert (msg["failed_stage"], msg["invoke"]["http_status"], msg["invoke"]["error_code"]) == \
        ("INVOKE", error.http_status, error.error_code)
    row = deps["repo"].get(IID)
    assert (row.status, row.failed_stage, row.invoke_http_status) == ("FAILED", "INVOKE", error.http_status)
    assert row.published_at is not None


def test_upload_failure_publishes_without_http_status(flow, deps):
    deps["store"].fail_put = UploadError("AccessDenied", "no s3:PutObject")

    flow.handle(record())

    [msg] = deps["repo"].outbox
    assert msg["invoke"] == {"http_status": None, "error_code": "AccessDenied", "message": "no s3:PutObject"}
    assert deps["invoker"].calls == []
    assert deps["repo"].get(IID).published_at is not None


def test_write_failure_propagates_and_leaves_nothing(flow, deps):
    deps["repo"].fail_write = True

    with pytest.raises(ConnectionError):  # 커밋하지 않도록 호출한 쪽에 알린다
        flow.handle(record())

    assert deps["repo"].rows == {} and deps["repo"].inbox == {} and deps["repo"].outbox == []
    assert deps["invoker"].calls == []


def test_each_new_offset_gets_new_inference_id(deps):
    ids = iter(["a", "b"])
    flow = RequestFlow(**deps, input_prefix="async/inputs/local", endpoint_name="ep", new_id=lambda: next(ids))

    flow.handle(record(offset=1, event_id="33333333-3333-4333-8333-333333333331"))
    flow.handle(record(offset=2, event_id="33333333-3333-4333-8333-333333333332"))  # 같은 내용 재요청도 요청건대로 처리

    assert [iid for _, iid in deps["invoker"].calls] == ["a", "b"]


# ── 같은 요청 재수신 (같은 헤더 id — 같은 offset, 또는 백엔드 재발행으로 다른 offset) ──


def _seed(deps, flow, **changes):
    deps["invoker"].error = InvokeError(500, "InternalFailure", "x") if changes.pop("fail", False) else None
    flow.handle(record())
    deps["repo"]._update(IID, **changes)
    deps["invoker"].calls.clear()
    deps["invoker"].error = None
    deps["repo"].outbox.clear()


@pytest.mark.parametrize("status", ["RECEIVED", "UPLOADED"])
def test_redelivery_before_invoke_resumes_with_same_id(flow, deps, status):
    _seed(deps, flow, status=status)

    flow.handle(record())

    assert deps["invoker"].calls == [(f"s3://bucket/async/inputs/local/{CARD}/{IID}.json", IID)]
    assert len(deps["repo"].rows) == 1
    assert deps["repo"].get(IID).status == "INVOKED"


def test_invoking_is_recorded_before_call(flow, deps):
    seen = []
    deps["invoker"].on_call = lambda iid: seen.append(deps["repo"].get(iid).status)

    flow.handle(record())

    assert seen == ["INVOKING"]  # 호출 직후 죽어도 다시 호출하지 않도록 먼저 남긴다
    assert deps["repo"].get(IID).status == "INVOKED"


@pytest.mark.parametrize("status", ["INVOKING", "INVOKED", "SUCCEEDED"])
def test_redelivery_after_invoke_does_nothing(flow, deps, status):
    _seed(deps, flow, status=status)

    flow.handle(record())

    assert deps["invoker"].calls == []
    assert deps["repo"].outbox == []


def test_redelivery_of_unpublished_invoke_failure_republishes(flow, deps):
    _seed(deps, flow, fail=True, published_at=None)  # outbox 도입 전에 발행하지 못한 행

    flow.handle(record())

    [msg] = deps["repo"].outbox
    assert (msg["inference_id"], msg["failed_stage"], msg["invoke"]["http_status"]) == (IID, "INVOKE", 500)
    assert deps["invoker"].calls == []
    assert deps["repo"].get(IID).published_at is not None


def test_redelivery_of_published_failure_does_nothing(flow, deps):
    _seed(deps, flow, fail=True)

    flow.handle(record())

    assert deps["repo"].outbox == []
    assert deps["invoker"].calls == []


def test_same_event_at_new_offset_is_not_invoked_again(flow, deps):
    flow.handle(record(offset=7))
    deps["invoker"].calls.clear()

    flow.handle(record(offset=9))  # 백엔드 쪽 재발행: 같은 헤더 id, 다른 offset

    assert deps["invoker"].calls == []
    assert len(deps["repo"].rows) == 1


@pytest.mark.parametrize("status", ["RECEIVED", "UPLOADED"])
def test_same_event_at_new_offset_resumes_before_invoke(flow, deps, status):
    _seed(deps, flow, status=status)

    flow.handle(record(offset=9))

    assert [iid for _, iid in deps["invoker"].calls] == [IID]
    assert len(deps["repo"].rows) == 1
