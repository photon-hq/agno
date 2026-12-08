"""Photon events: what the stream and webhooks hand over, and which deliveries are refused.

The stream keeps a ``message.*`` event whose message cannot be answered (``message`` is unset) so its
cursor can move on; a webhook refuses such a ``message.received`` so the route can answer 400.
"""

import json
from typing import Any

import pytest
from photon_api import WebhookVerificationError
from support import HUMAN, LINE, PROJECT, SPACE, WEBHOOK_SECRET, event_json, signed

from agno_photon import PhotonEvent, PhotonMessage, parse_webhook

GROUP = {
    "type": "group",
    "parts": [
        {"type": "text", "text": "look"},
        {"type": "attachment", "attachmentId": "pho_att_1"},
        {"type": "text", "text": "here"},
    ],
}


def without(raw: dict[str, Any], *path: str) -> dict[str, Any]:
    """``raw`` with the key at ``path`` removed."""
    target = raw
    for key in path[:-1]:
        target = target[key]
    del target[path[-1]]
    return raw


def test_event_carries_its_identity_position_and_message() -> None:
    raw = event_json(GROUP)

    event = PhotonEvent.from_api(raw, seq=7)

    assert (event.id, event.type, event.seq, event.project_id, event.raw) == (
        "evt_1",
        "message.received",
        7,
        PROJECT,
        raw,
    )
    assert event.message == PhotonMessage(
        id="pho_msg_evt_1", platform="imessage", space_id=SPACE, sender_id=HUMAN, agent_user_id=LINE, content=GROUP
    )
    assert (event.message.text(), event.message.attachment_ids()) == ("look\nhere", ["pho_att_1"])


@pytest.mark.parametrize(
    "content,mentions",
    [
        ({"type": "text", "text": "hi"}, None),
        ({"type": "text", "text": "hi", "mentions": "pho_usr_a"}, None),
        ({"type": "text", "text": "hi", "mentions": []}, []),
        (
            {"type": "text", "text": "hi", "mentions": ["pho_usr_a", {"id": "pho_usr_b"}, {"name": "c"}, 3, ""]},
            ["pho_usr_a", "pho_usr_b"],
        ),
        (
            {"type": "group", "mentions": ["pho_usr_a"], "parts": [{"type": "text", "text": "hi", "mentions": []}]},
            ["pho_usr_a"],
        ),
        (
            {"type": "group", "parts": [{"type": "text", "text": "hi", "mentions": [{"id": "pho_usr_b"}]}]},
            ["pho_usr_b"],
        ),
    ],
    ids=["not-reported", "not-a-list", "nobody", "ids-objects-and-junk", "top-level-and-part", "in-a-part"],
)
def test_mentions_are_read_from_the_content_and_its_parts(content: dict[str, Any], mentions: list[str] | None) -> None:
    message = PhotonMessage.from_api(event_json(content)["data"]["object"])

    assert message.mentions == mentions


def test_slack_messages_carry_their_space_kind_and_thread() -> None:
    top = PhotonMessage.from_api(event_json(platform="slack", space_kind="group")["data"]["object"])
    reply = PhotonMessage.from_api(event_json(platform="slack", parent_message_id="pho_msg_root")["data"]["object"])
    other = PhotonMessage.from_api(event_json(space_kind="direct", parent_message_id="pho_msg_root")["data"]["object"])
    dm = PhotonMessage.from_api(event_json(platform="slack", space_kind="direct")["data"]["object"])
    unknown_kind = PhotonMessage.from_api(event_json(platform="slack")["data"]["object"])

    assert (top.space_kind, top.thread_id, top.conversation_key) == ("group", "pho_msg_evt_1", f"{SPACE}:pho_msg_evt_1")
    assert (reply.space_kind, reply.thread_id, reply.conversation_key) == (
        None,
        "pho_msg_root",
        f"{SPACE}:pho_msg_root",
    )
    assert (other.space_kind, other.thread_id, other.conversation_key) == ("direct", None, SPACE)
    assert (dm.thread_id, dm.conversation_key) == (None, SPACE)
    assert (unknown_kind.thread_id, unknown_kind.conversation_key) == (None, SPACE)


@pytest.mark.parametrize(
    "raw",
    [
        without(event_json(), "data", "object", "sentBy"),
        event_json({"type": "group", "parts": [None]}, type="message.updated"),
        {"id": "evt_1", "type": "space.updated", "data": {"projectId": PROJECT, "object": {"id": SPACE}}},
    ],
    ids=["message-without-sender", "message-with-malformed-content", "not-a-message-event"],
)
def test_stream_keeps_events_without_an_answerable_message(raw: dict[str, Any]) -> None:
    event = PhotonEvent.from_api(raw, seq=1)

    assert event.id == "evt_1" and event.message is None


@pytest.mark.parametrize(
    "raw",
    [
        {**event_json(), "id": ""},
        {**event_json(), "type": ["message.received"]},
        {**event_json(), "data": ["not", "an", "object"]},
        {**event_json(), "data": {"projectId": PROJECT, "object": "pho_msg_1"}},
    ],
    ids=["empty-id", "type-not-a-string", "data-not-an-object", "object-not-an-object"],
)
def test_events_without_identity_or_data_are_refused(raw: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        PhotonEvent.from_api(raw, seq=1)


@pytest.mark.parametrize(
    "raw",
    [event_json(), event_json({"type": "group", "parts": [None]}, type="message.updated")],
    ids=["message-received", "other-message-event-with-unreadable-message"],
)
def test_webhook_returns_a_verified_event_of_the_project(raw: dict[str, Any]) -> None:
    body = json.dumps(raw).encode()

    event = parse_webhook(body, signed(body), WEBHOOK_SECRET, expected_project_id=PROJECT)

    assert event == PhotonEvent.from_api(raw)


def test_webhook_with_a_foreign_signature_is_refused() -> None:
    body = json.dumps(event_json()).encode()
    other_secret = "whsec_" + "b3RoZXIta2V5"

    with pytest.raises(WebhookVerificationError):
        parse_webhook(body, signed(body, other_secret), WEBHOOK_SECRET)


@pytest.mark.parametrize(
    "body",
    [
        b"{",
        json.dumps({**event_json(), "data": ["not", "an", "object"]}).encode(),
        json.dumps({**event_json(), "data": {**event_json()["data"], "projectId": "pho_prj_other"}}).encode(),
        json.dumps(without(event_json(), "data", "object", "receivedBy")).encode(),
        json.dumps(event_json({"type": "text", "text": ["not", "text"]})).encode(),
    ],
    ids=["bad-json", "envelope-shape", "other-project", "missing-routing-id", "malformed-content"],
)
def test_webhook_refuses_a_message_it_cannot_answer(body: bytes) -> None:
    with pytest.raises(ValueError):
        parse_webhook(body, signed(body), WEBHOOK_SECRET, expected_project_id=PROJECT)
