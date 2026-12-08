"""PhotonResponder: which events run the entity, what the run receives, and how its answer is sent."""

import asyncio
import io
import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest
import respx
from agno.run.base import RunStatus
from agno.workflow import Step, StepInput, StepOutput, Workflow
from PIL import Image as PILImage
from pillow_heif import register_heif_opener
from support import (
    HUMAN,
    LINE,
    PNG,
    SPACE,
    TEXT,
    ClientFactory,
    FakeEntity,
    RunResult,
    api_url,
    attachment_json,
    event_json,
    message_json,
    problem,
    typing_json,
)

from agno_photon import Disposition, PhotonEvent, PhotonResponder
from agno_photon.agentos import PhotonInterface

PHOTO = {"type": "attachment", "attachmentId": "pho_att_1"}
CAPTIONED_PHOTO = {"type": "group", "parts": [{"type": "text", "text": "what is this?"}, PHOTO]}
DEFAULT_ERROR_MESSAGE = "Sorry, something went wrong. Please try again."
ResponderFactory = Callable[..., PhotonResponder]


def inbound(content: dict[str, Any] = TEXT, **fields: Any) -> PhotonEvent:
    return PhotonEvent.from_api(event_json(content, **fields))


def decompression_bomb() -> bytes:
    """A TIFF of a few kilobytes that declares 64 million pixels."""
    buffer = io.BytesIO()
    PILImage.new("1", (8000, 8000)).save(buffer, "TIFF", compression="group4")
    return buffer.getvalue()


def image_bytes(format: str, size: tuple[int, int], orientation: int | None = None) -> bytes:
    register_heif_opener()
    buffer = io.BytesIO()
    options: dict[str, Any] = {}
    if orientation is not None:
        exif = PILImage.Exif()
        exif[0x0112] = orientation
        options["exif"] = exif
    PILImage.new("RGB", size, "blue").save(buffer, format, **options)
    return buffer.getvalue()


@pytest.fixture
def make_responder(make_client: ClientFactory) -> ResponderFactory:
    client = make_client()

    def make(entity: FakeEntity | Workflow, **options: Any) -> PhotonResponder:
        return PhotonResponder(entity.agent if isinstance(entity, FakeEntity) else entity, client, **options)

    return make


@pytest.fixture
def replies(photon: respx.MockRouter) -> respx.Route:
    return photon.post(api_url("/messages")).respond(202, json=message_json())


def texts(route: respx.Route) -> list[tuple[str, str]]:
    """The text and idempotency key of each send."""
    return [
        (json.loads(call.request.content)["content"]["text"], call.request.headers["idempotency-key"])
        for call in route.calls
    ]


@pytest.mark.parametrize(
    "raw,disposition",
    [
        (event_json(), Disposition.HANDLED),
        (event_json({"type": "reaction", "reaction": "love"}), Disposition.SKIPPED),
        (event_json(sender_id=LINE), Disposition.SKIPPED),
        (event_json(type="message.updated"), Disposition.SKIPPED),
        (event_json(receiver_id=None), Disposition.SKIPPED),
    ],
    ids=["text-from-a-person", "reaction", "sent-by-the-line-itself", "not-received", "no-receiving-line"],
)
async def test_only_messages_people_send_to_a_line_run_the_entity(
    make_responder: ResponderFactory, replies: respx.Route, raw: dict[str, Any], disposition: Disposition
) -> None:
    entity = FakeEntity()

    assert await make_responder(entity).handle(PhotonEvent.from_api(raw)) is disposition

    ran = disposition is Disposition.HANDLED
    assert len(entity.runs) == len(replies.calls) == int(ran)


async def test_run_gets_the_identity_context_and_photo_then_its_answer_is_sent(
    make_responder: ResponderFactory, photon: respx.MockRouter, replies: respx.Route
) -> None:
    photon.get(api_url("/attachments/pho_att_1")).respond(json=attachment_json(size=len(PNG)))
    photon.get(api_url("/attachments/pho_att_1/content")).respond(content=PNG)
    entity = FakeEntity()

    assert await make_responder(entity).handle(inbound(CAPTIONED_PHOTO)) is Disposition.HANDLED

    [run] = entity.runs
    [image] = run.pop("images")
    assert (image.content, image.mime_type) == (PNG, "image/png")
    assert run == {
        "input": "what is this?",
        "user_id": HUMAN,
        "session_id": SPACE,
        "dependencies": {
            "photon": {
                "space_id": SPACE,
                "message_id": "pho_msg_evt_1",
                "platform": "imessage",
                "sender_id": HUMAN,
                "reach": "conversation",
                "attachment_ids": ["pho_att_1"],
            }
        },
        "add_dependencies_to_context": True,
    }
    request = replies.calls.last.request
    assert json.loads(request.content) == {
        "spaceId": SPACE,
        "senderId": LINE,
        "content": {"type": "text", "text": "hello back", "format": "plain"},
    }
    assert request.headers["idempotency-key"] == "evt_1.reply"


async def test_a_caption_and_its_photo_from_one_sender_are_one_run(
    make_responder: ResponderFactory, photon: respx.MockRouter, replies: respx.Route
) -> None:
    photon.get(api_url("/attachments/pho_att_1")).respond(json=attachment_json(size=len(PNG)))
    photon.get(api_url("/attachments/pho_att_1/content")).respond(content=PNG)
    entity = FakeEntity()
    batch = [
        inbound({"type": "text", "text": "what is this?"}, event_id="evt_1"),
        inbound(PHOTO, event_id="evt_2"),
        inbound(TEXT, event_id="evt_3", sender_id="pho_usr_carol"),
    ]

    outcomes = await make_responder(entity).handle_batch(batch)

    assert outcomes == dict.fromkeys(("evt_1", "evt_2", "evt_3"), Disposition.HANDLED)
    assert [run["user_id"] for run in entity.runs] == [HUMAN, "pho_usr_carol"]
    first = entity.runs[0]
    assert first["input"] == "what is this?" and first["images"][0].content == PNG
    assert first["dependencies"]["photon"]["message_ids"] == ["pho_msg_evt_1", "pho_msg_evt_2"]
    assert first["dependencies"]["photon"]["message_id"] == "pho_msg_evt_2"
    assert [key for _, key in texts(replies)] == ["evt_2.reply", "evt_3.reply"]


async def test_turns_in_a_group_space_keep_their_order(make_responder: ResponderFactory, replies: respx.Route) -> None:
    entity = FakeEntity()
    turns = [(HUMAN, "who owns this?"), ("pho_usr_alice", "I do"), (HUMAN, "thanks")]
    batch = [
        inbound({"type": "text", "text": text}, event_id=f"evt_{index}", sender_id=sender)
        for index, (sender, text) in enumerate(turns)
    ]
    batch.insert(1, inbound(TEXT, event_id="evt_other", space_id="pho_spc_other"))

    await make_responder(entity).handle_batch(batch)

    in_group = [(run["user_id"], run["input"]) for run in entity.runs if run["session_id"] == SPACE]
    assert in_group == turns and len(entity.runs) == 4


def slack(content: dict[str, Any] = TEXT, *, space_kind: str = "group", **fields: Any) -> PhotonEvent:
    """A message in a Slack space; a channel unless ``space_kind`` says otherwise."""
    return inbound(content, platform="slack", space_kind=space_kind, **fields)


def mentioning(*user_ids: Any, text: str = "hi") -> dict[str, Any]:
    return {"type": "text", "text": text, "mentions": list(user_ids)}


def parents(route: respx.Route) -> list[str | None]:
    """The parent message of each send."""
    return [json.loads(call.request.content).get("parentMessageId") for call in route.calls]


@pytest.mark.parametrize(
    "event",
    [
        slack(mentioning()),
        slack(mentioning("pho_usr_alice", {"id": "pho_usr_carol"})),
        slack({"type": "group", "parts": [{"type": "text", "text": "hi", "mentions": ["pho_usr_alice"]}, PHOTO]}),
    ],
    ids=["nobody-mentioned", "someone-else-mentioned", "someone-else-mentioned-in-a-part"],
)
async def test_a_slack_channel_message_that_does_not_mention_the_line_is_skipped(
    make_responder: ResponderFactory, replies: respx.Route, event: PhotonEvent
) -> None:
    entity = FakeEntity()

    assert await make_responder(entity).handle(event) is Disposition.SKIPPED

    assert entity.runs == [] and not replies.called


@pytest.mark.parametrize(
    "content",
    [
        mentioning("pho_usr_alice", LINE),
        mentioning({"id": LINE}, 7, None),
        {"type": "group", "parts": [{"type": "text", "text": "hi", "mentions": [LINE]}]},
    ],
    ids=["id", "object-among-junk", "in-a-part"],
)
async def test_a_slack_message_that_mentions_the_line_is_answered_in_its_thread(
    make_responder: ResponderFactory, replies: respx.Route, content: dict[str, Any]
) -> None:
    entity = FakeEntity()
    batch = [
        slack(content, event_id="evt_top"),
        slack(content, event_id="evt_reply", sender_id="pho_usr_carol", parent_message_id="pho_msg_root"),
    ]

    outcomes = await make_responder(entity).handle_batch(batch)

    assert outcomes == {"evt_top": Disposition.HANDLED, "evt_reply": Disposition.HANDLED}
    assert [run["session_id"] for run in entity.runs] == [f"{SPACE}:pho_msg_evt_top", f"{SPACE}:pho_msg_root"]
    assert [run["dependencies"]["photon"]["thread_id"] for run in entity.runs] == ["pho_msg_evt_top", "pho_msg_root"]
    assert parents(replies) == ["pho_msg_evt_top", "pho_msg_root"]


@pytest.mark.parametrize(
    "event",
    [
        slack(mentioning(), space_kind="direct"),
        slack(TEXT, space_kind="direct"),
        inbound(mentioning(), platform="slack"),
    ],
    ids=["slack-dm", "dm-without-mentions", "space-kind-missing"],
)
async def test_a_direct_message_is_answered_without_a_mention_and_stays_flat(
    make_responder: ResponderFactory, replies: respx.Route, event: PhotonEvent
) -> None:
    entity = FakeEntity()

    assert await make_responder(entity).handle(event) is Disposition.HANDLED

    [run] = entity.runs
    assert run["session_id"] == SPACE and "thread_id" not in run["dependencies"]["photon"]
    assert parents(replies) == [None]


async def test_a_reply_in_a_slack_dm_thread_is_answered_in_that_thread(
    make_responder: ResponderFactory, replies: respx.Route
) -> None:
    entity = FakeEntity()
    event = slack(mentioning(), space_kind="direct", parent_message_id="pho_msg_root")

    assert await make_responder(entity).handle(event) is Disposition.HANDLED

    [run] = entity.runs
    assert run["session_id"] == f"{SPACE}:pho_msg_root" and run["dependencies"]["photon"]["thread_id"] == "pho_msg_root"
    assert parents(replies) == ["pho_msg_root"]


async def test_a_group_on_a_platform_without_mentions_is_answered_as_before(
    make_responder: ResponderFactory, replies: respx.Route
) -> None:
    entity = FakeEntity()

    assert await make_responder(entity).handle(inbound(space_kind="group")) is Disposition.HANDLED

    [run] = entity.runs
    assert run["session_id"] == SPACE and "thread_id" not in run["dependencies"]["photon"]
    assert parents(replies) == [None]


async def test_two_slack_threads_in_one_channel_are_separate_conversations(
    make_responder: ResponderFactory, replies: respx.Route
) -> None:
    entity = FakeEntity()
    batch = [
        slack(mentioning(LINE, text="first"), event_id="evt_1", parent_message_id="pho_msg_a"),
        slack(mentioning(LINE, text="second"), event_id="evt_2", parent_message_id="pho_msg_b"),
        slack(mentioning(LINE, text="third"), event_id="evt_3", parent_message_id="pho_msg_a"),
    ]

    await make_responder(entity).handle_batch(batch)

    assert [(run["session_id"], run["input"]) for run in entity.runs] == [
        (f"{SPACE}:pho_msg_a", "first\nthird"),
        (f"{SPACE}:pho_msg_b", "second"),
    ]
    assert parents(replies) == ["pho_msg_a", "pho_msg_b"]


async def test_respond_to_all_answers_messages_that_do_not_mention_the_line(
    make_responder: ResponderFactory, replies: respx.Route
) -> None:
    entity = FakeEntity()

    assert await make_responder(entity, respond_to="all").handle(slack(mentioning())) is Disposition.HANDLED

    assert len(entity.runs) == 1 and parents(replies) == ["pho_msg_evt_1"]


def test_respond_to_must_be_mentions_or_all(make_client: ClientFactory) -> None:
    with pytest.raises(ValueError, match="respond_to"):
        PhotonResponder(FakeEntity().agent, make_client(), respond_to="everyone")  # type: ignore[arg-type]
    assert PhotonResponder(FakeEntity().agent, make_client()).respond_to == "mentions"
    interface = PhotonInterface(agent=FakeEntity().agent, client=make_client(), respond_to="all")
    assert interface.responder.respond_to == "all"


@pytest.mark.parametrize(
    "meta,image,image_size,note",
    [
        (attachment_json(content_type="image/tiff"), ("TIFF", (400, 300), 6), (300, 400), None),
        (attachment_json(content_type="image/tiff"), ("TIFF", (4000, 3000), None), (2048, 1536), None),
        (attachment_json(content_type="image/heic"), ("HEIF", (96, 72), None), (96, 72), None),
        (
            attachment_json(content_type="image/heic"),
            None,
            None,
            "(Attachment pho_att_1 (image/heic) could not be shown to you.)",
        ),
        (
            attachment_json(filename="doc.pdf", content_type="application/pdf", size=4),
            None,
            None,
            "(Attachment pho_att_1: doc.pdf, application/pdf, 4 bytes. It was not opened for you. If you need its "
            "content, read it with your tools, for example download_attachment to save it as a local file; if none "
            "of your tools can read it, say so.)",
        ),
        (problem(404, code="ATTACHMENT_NOT_FOUND"), None, None, "(Attachment pho_att_1 could not be read.)"),
        (
            attachment_json(content_type="image/tiff"),
            decompression_bomb(),
            None,
            "(Attachment pho_att_1 (image/tiff) could not be shown to you.)",
        ),
    ],
    ids=[
        "exif-orientation-applied",
        "large-tiff-scaled",
        "heic-converted",
        "broken-heic",
        "document",
        "unreadable",
        "too-many-pixels",
    ],
)
async def test_attachments_become_images_the_model_reads_or_notes(
    make_responder: ResponderFactory,
    photon: respx.MockRouter,
    replies: respx.Route,
    meta: dict[str, Any] | httpx.Response,
    image: tuple[str, tuple[int, int], int | None] | bytes | None,
    image_size: tuple[int, int] | None,
    note: str | None,
) -> None:
    photon.get(api_url("/attachments/pho_att_1")).mock(
        return_value=meta if isinstance(meta, httpx.Response) else httpx.Response(200, json=meta)
    )
    data = image if isinstance(image, bytes) else image_bytes(*image) if image else b"not an image"
    photon.get(api_url("/attachments/pho_att_1/content")).respond(content=data)
    entity = FakeEntity()

    await make_responder(entity).handle(inbound(CAPTIONED_PHOTO))

    [run] = entity.runs
    assert run["input"] == "what is this?" + (f"\n{note}" if note else "")
    if image_size is None:
        assert run["images"] is None
    else:
        [converted] = run["images"]
        assert converted.mime_type == "image/jpeg"
        assert PILImage.open(io.BytesIO(converted.content)).size == image_size


async def test_a_photo_served_before_its_final_bytes_is_downloaded_again(
    make_responder: ResponderFactory, photon: respx.MockRouter, replies: respx.Route
) -> None:
    jpeg = image_bytes("JPEG", (8, 8))
    photon.get(api_url("/attachments/pho_att_1")).respond(json=attachment_json(content_type="image/jpeg"))
    content = photon.get(api_url("/attachments/pho_att_1/content")).mock(
        side_effect=[httpx.Response(200, content=b"\x00whatsapp-encrypted-media"), httpx.Response(200, content=jpeg)]
    )
    entity = FakeEntity()

    await make_responder(entity).handle(inbound(PHOTO))

    [image] = entity.runs[0]["images"]
    assert (image.content, image.mime_type) == (jpeg, "image/jpeg")
    assert content.call_count == 2


@pytest.mark.parametrize("enabled,accepted", [(False, True), (True, True), (True, False)])
async def test_typing_indicator_is_opt_in_and_best_effort(
    make_responder: ResponderFactory, photon: respx.MockRouter, replies: respx.Route, enabled: bool, accepted: bool
) -> None:
    typing = photon.post(api_url(f"/spaces/{SPACE}/typing")).mock(
        side_effect=lambda request: (
            httpx.Response(202, json=typing_json(json.loads(request.content)["typing"]))
            if accepted
            else problem(422, code="OPERATION_UNAVAILABLE", title="No typing on this line")
        )
    )

    await make_responder(FakeEntity(), typing_indicator=enabled).handle(inbound())

    assert [json.loads(call.request.content) for call in typing.calls] == (
        [{"senderId": LINE, "typing": True}, {"senderId": LINE, "typing": False}] if enabled else []
    )
    assert replies.call_count == 1


@pytest.mark.parametrize(
    "result,disposition",
    [
        (RunResult(is_paused=True), Disposition.SKIPPED),
        (RunResult(content="Run run_1 was cancelled", status=RunStatus.cancelled), Disposition.SKIPPED),
        (RunResult(content=""), Disposition.HANDLED),
    ],
    ids=["paused-for-confirmation", "cancelled", "empty-answer"],
)
async def test_no_automatic_reply_without_an_answer(
    make_responder: ResponderFactory, replies: respx.Route, result: RunResult, disposition: Disposition
) -> None:
    entity = FakeEntity(result)

    assert await make_responder(entity).handle(inbound()) is disposition

    assert len(entity.runs) == 1 and not replies.called


async def fail_run(run: dict[str, Any]) -> None:
    raise RuntimeError("model unavailable")


def fail_step(step_input: StepInput) -> StepOutput:
    raise RuntimeError("model unavailable")


def failing_entity(failure: str) -> FakeEntity | Workflow:
    if failure == "raised":
        return FakeEntity(during_run=fail_run)
    if failure == "status":
        return FakeEntity(RunResult(content="model unavailable", status=RunStatus.error))
    # Agno reports this run as completed, with the step's error text as its content.
    return Workflow(name="failing", steps=[Step(name="answer", executor=fail_step)], telemetry=False)


@pytest.mark.parametrize(
    "failure,error_message",
    [
        ("raised", DEFAULT_ERROR_MESSAGE),
        ("status", "Try again later."),
        ("status", None),
        ("workflow-last-step", DEFAULT_ERROR_MESSAGE),
    ],
    ids=["raised-default-message", "error-status-custom-message", "no-message", "workflow-last-step-failed"],
)
async def test_failed_run_sends_the_error_message(
    make_responder: ResponderFactory, replies: respx.Route, failure: str, error_message: str | None
) -> None:
    entity = failing_entity(failure)
    options = {} if error_message == DEFAULT_ERROR_MESSAGE else {"error_message": error_message}

    assert await make_responder(entity, **options).handle(inbound()) is Disposition.HANDLED

    assert texts(replies) == ([(error_message, "evt_1.error")] if error_message else [])


async def test_a_delivery_is_answered_once_even_when_repeated_during_its_run(
    make_responder: ResponderFactory, replies: respx.Route
) -> None:
    entered, release = asyncio.Event(), asyncio.Event()

    async def wait(run: dict[str, Any]) -> None:
        entered.set()
        await release.wait()

    entity = FakeEntity(during_run=wait)
    responder = make_responder(entity)
    event = inbound()
    first = asyncio.create_task(responder.handle(event))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        assert await responder.handle(event) is Disposition.RETRY
    finally:
        release.set()
    assert await asyncio.wait_for(first, 5) is Disposition.HANDLED

    assert await responder.handle(event) is Disposition.HANDLED
    assert len(entity.runs) == 1 and replies.call_count == 1


async def test_an_unexpected_failure_skips_its_group_and_keeps_later_groups(
    make_responder: ResponderFactory, replies: respx.Route
) -> None:
    async def unserializable_answer_in_first_space(run: dict[str, Any]) -> None:
        entity.result = RunResult(content={"answer": object()} if run["session_id"] == SPACE else "fine")

    entity = FakeEntity(during_run=unserializable_answer_in_first_space)
    batch = [inbound(event_id="evt_1"), inbound(event_id="evt_2", space_id="pho_spc_2")]

    outcomes = await make_responder(entity).handle_batch(batch)

    assert outcomes == {"evt_1": Disposition.SKIPPED, "evt_2": Disposition.HANDLED}
    assert [json.loads(call.request.content)["spaceId"] for call in replies.calls] == ["pho_spc_2"]


def unavailable(request: httpx.Request) -> httpx.Response:
    return httpx.Response(503, headers={"retry-after": "0"})


def rate_limited(request: httpx.Request) -> httpx.Response:
    return httpx.Response(429, headers={"retry-after": "0"})


def connection_lost(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("connection reset", request=request)


def rejected(request: httpx.Request) -> httpx.Response:
    return problem(400, code="CONTENT_REJECTED", title="Rejected")


def unreadable_acceptance(request: httpx.Request) -> httpx.Response:
    return httpx.Response(202, json={"unexpected": True})


@pytest.mark.parametrize(
    "failure,disposition",
    [
        (unavailable, Disposition.RETRY),
        (rate_limited, Disposition.RETRY),
        (connection_lost, Disposition.RETRY),
        (rejected, Disposition.SKIPPED),
        (unreadable_acceptance, Disposition.SKIPPED),
    ],
    ids=["5xx", "429", "transport", "4xx", "response-invalid"],
)
async def test_a_reply_photon_could_not_take_yet_is_resent_without_running_again(
    make_responder: ResponderFactory,
    photon: respx.MockRouter,
    failure: Callable[[httpx.Request], httpx.Response],
    disposition: Disposition,
) -> None:
    failing = True

    def send(request: httpx.Request) -> httpx.Response:
        return failure(request) if failing else httpx.Response(202, json=message_json())

    route = photon.post(api_url("/messages")).mock(side_effect=send)
    entity = FakeEntity()
    responder = make_responder(entity)

    assert await responder.handle(inbound()) is disposition
    attempts = route.call_count
    failing = False

    assert await responder.handle(inbound()) is Disposition.HANDLED
    assert len(entity.runs) == 1
    if disposition is Disposition.RETRY:
        assert route.call_count == attempts + 1
        assert {(call.request.content, call.request.headers["idempotency-key"]) for call in route.calls} == {
            (route.calls.last.request.content, "evt_1.reply")
        }
    else:
        assert route.call_count == attempts
