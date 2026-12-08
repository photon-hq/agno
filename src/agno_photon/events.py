"""Photon events as delivered by the event stream or a signed webhook.

One validation, two policies: ``PhotonMessage.from_api`` decides whether a message carries the
identity and content needed to answer it. The event stream keeps an event whose message fails that
check, with ``message`` unset, so its cursor can move past it; ``parse_webhook`` rejects such a
``message.received`` outright, so the HTTP route can answer 400.
"""

import json
from collections.abc import Mapping
from typing import Any

from photon_api import verify_webhook
from pydantic import BaseModel, Field

__all__ = ["PhotonEvent", "PhotonMessage", "parse_webhook"]


def _nonempty_string(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _related_id(record: Mapping[str, Any], name: str) -> str | None:
    relation = record.get(name)
    if relation is None:
        return None
    if not isinstance(relation, Mapping):
        raise ValueError(f"Malformed Photon message relationship: {name}")
    related = relation.get("id")
    return related if _nonempty_string(related) else None


def _content_parts(content: Any) -> list[dict[str, Any]]:
    if not isinstance(content, Mapping) or not _nonempty_string(content.get("type")):
        raise ValueError("Missing Photon message content type")
    parts = content.get("parts") if content["type"] == "group" else [content]
    if not isinstance(parts, list) or any(not isinstance(part, dict) for part in parts):
        raise ValueError("Malformed Photon message content")
    for part in parts:
        if part.get("type") == "text" and not isinstance(part.get("text"), str):
            raise ValueError("Malformed Photon message text")
        if part.get("type") == "attachment" and not _nonempty_string(part.get("attachmentId")):
            raise ValueError("Missing Photon attachment identity")
    return parts


def _mention_ids(value: Any) -> list[str]:
    """User ids from a ``mentions`` list: strings, or objects with an ``id`` string. Anything else is ignored."""
    ids: list[str] = []
    for mention in value:
        mention_id = mention.get("id") if isinstance(mention, Mapping) else mention
        if isinstance(mention_id, str) and mention_id.strip():
            ids.append(mention_id)
    return ids


def _mentions(content: Mapping[str, Any]) -> list[str] | None:
    """Who a message mentions, from its content and, for a group, its parts. ``None`` when the content
    has no ``mentions`` list: the platform does not report mentions."""
    lists = [content.get("mentions")]
    if content.get("type") == "group":
        lists += [part.get("mentions") for part in content.get("parts") or [] if isinstance(part, Mapping)]
    reported = [value for value in lists if isinstance(value, list)]
    if not reported:
        return None
    return list(dict.fromkeys(mention for value in reported for mention in _mention_ids(value)))


class PhotonMessage(BaseModel):
    """The fields of a message needed to answer it. ``agent_user_id`` is the line that received it.

    ``space_kind`` is the kind of its space (``"direct"``, ``"group"``, or ``"thread"``), if Photon
    sent it. ``mentions`` are the user ids the message mentions, or ``None`` when the platform does
    not report mentions.
    """

    id: str
    platform: str
    space_id: str
    sender_id: str
    agent_user_id: str | None = None
    content: dict[str, Any] = Field(default_factory=dict)
    parent_message_id: str | None = None
    space_kind: str | None = None
    mentions: list[str] | None = None

    @classmethod
    def from_api(cls, message: Mapping[str, Any]) -> "PhotonMessage":
        """Validate a Photon message object. Raises ``ValueError`` when it cannot be answered."""
        space_id, sender_id = _related_id(message, "space"), _related_id(message, "sentBy")
        message_id, platform = message.get("id"), message.get("platform")
        if not (_nonempty_string(message_id) and _nonempty_string(platform) and space_id and sender_id):
            raise ValueError("Missing Photon message routing identity")
        _content_parts(message.get("content"))
        space_kind = message["space"].get("kind")
        return cls(
            id=str(message_id),
            platform=str(platform),
            space_id=space_id,
            sender_id=sender_id,
            agent_user_id=_related_id(message, "receivedBy"),
            content=dict(message["content"]),
            parent_message_id=message.get("parentMessageId"),
            space_kind=space_kind if _nonempty_string(space_kind) else None,
            mentions=_mentions(message["content"]),
        )

    @property
    def thread_id(self) -> str | None:
        """The root message of the Slack thread this message is in: its parent, or, outside a direct
        space, the message itself, which starts a thread. ``None`` for a top-level direct message, which
        stays flat (a missing space kind counts as direct), and on other platforms."""
        if self.platform != "slack":
            return None
        if _nonempty_string(self.parent_message_id):
            return self.parent_message_id
        return None if self.space_kind in (None, "direct") else self.id

    @property
    def conversation_key(self) -> str:
        """What one conversation is keyed by: the space, or on Slack the space and the thread root."""
        thread_id = self.thread_id
        return f"{self.space_id}:{thread_id}" if thread_id else self.space_id

    def is_addressed_to_agent(self) -> bool:
        """Whether the message asks for an answer: it is in a direct space, its platform does not report
        mentions, or it mentions the line that received it. A missing space kind counts as direct."""
        return (
            self.space_kind in (None, "direct")
            or self.mentions is None
            or (self.agent_user_id is not None and self.agent_user_id in self.mentions)
        )

    @property
    def content_type(self) -> str:
        content_type: str = self.content.get("type", "")
        return content_type

    def text(self) -> str:
        """The text of a text message, or the text parts of a group joined by newlines."""
        return "\n".join(part["text"] for part in _content_parts(self.content) if part.get("type") == "text")

    def attachment_ids(self) -> list[str]:
        """Attachment ids of an attachment message, or of the attachment parts of a group."""
        return [part["attachmentId"] for part in _content_parts(self.content) if part.get("type") == "attachment"]


class PhotonEvent(BaseModel):
    """One Photon event.

    ``raw`` is the event exactly as delivered, for event types and fields this package does not
    model. ``message`` is set for ``message.*`` events whose message can be answered. ``seq`` is
    the stream position; webhook events have none.
    """

    id: str
    type: str
    seq: int | None = None
    project_id: str | None = None
    message: PhotonMessage | None = None
    raw: dict[str, Any] = Field(default_factory=dict)

    @classmethod
    def from_api(cls, event: Mapping[str, Any], seq: int | None = None) -> "PhotonEvent":
        """Read a delivered event. Raises ``ValueError`` only when the event has no identity or data."""
        if not isinstance(event, Mapping) or not all(_nonempty_string(event.get(key)) for key in ("id", "type")):
            raise ValueError("Malformed Photon event identity")
        data = event.get("data")
        data = {} if data is None else data
        if not isinstance(data, Mapping):
            raise ValueError("Malformed Photon event data")
        obj = data.get("object")
        obj = {} if obj is None else obj
        if not isinstance(obj, Mapping):
            raise ValueError("Malformed Photon event object")
        message = None
        if event["type"].startswith("message."):
            try:
                message = PhotonMessage.from_api(obj)
            except ValueError:
                message = None
        return cls(
            id=event["id"],
            type=event["type"],
            seq=seq,
            project_id=data.get("projectId"),
            message=message,
            raw=dict(event),
        )


def parse_webhook(
    body: bytes, headers: Mapping[str, str], secret: str, *, expected_project_id: str | None = None
) -> PhotonEvent:
    """Verify a webhook signature and read its event, optionally binding it to a project.

    Raises ``WebhookVerificationError`` for an invalid signature, and ``ValueError`` for a malformed
    event or a ``message.received`` that cannot be answered.
    """
    verify_webhook(body, headers, secret=secret)
    payload = json.loads(body)
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or not isinstance(data.get("object"), dict):
        raise ValueError("Malformed Photon webhook envelope")
    project_id = data.get("projectId")
    if not _nonempty_string(project_id) or (expected_project_id is not None and project_id != expected_project_id):
        raise ValueError("Photon webhook project does not match the configured project")
    event = PhotonEvent.from_api(payload)
    if event.type == "message.received" and (event.message is None or not event.message.agent_user_id):
        raise ValueError("Missing Photon message routing identity")
    return event
