"""Turn inbound Photon messages into an agent run and, if the agent did not reply itself, a reply."""

import json
import logging
from collections import OrderedDict
from contextlib import AbstractContextManager, nullcontext, suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Union, get_args

from pydantic import BaseModel

from agno_photon._api import MessageContent, is_retryable
from agno_photon._media import prepare_media
from agno_photon._reply import Reach, ReplyScope, ReplyTarget, event_key, reply_scope
from agno_photon._results import PhotonToolError
from agno_photon.client import PhotonClient
from agno_photon.delivery import Disposition
from agno_photon.events import PhotonEvent, PhotonMessage

if TYPE_CHECKING:
    from agno.agent import Agent, RemoteAgent
    from agno.team import RemoteTeam, Team
    from agno.workflow import Workflow

__all__ = ["DEFAULT_ERROR_MESSAGE", "Entity", "PhotonResponder"]

logger = logging.getLogger(__name__)

DEFAULT_ERROR_MESSAGE = "Sorry, something went wrong. Please try again."
_ANSWERED_CONTENT = {"text", "attachment", "group"}
_RECENT_EVENTS = 1024

Entity = Union["Agent", "RemoteAgent", "Team", "RemoteTeam", "Workflow"]
"""What answers: an Agno Agent, Team, or Workflow, or a remote Agent or Team."""


@dataclass(frozen=True)
class _Reply:
    """A reply that was computed but not yet accepted by Photon."""

    target: ReplyTarget
    text: str
    idempotency_key: str
    event_ids: tuple[str, ...]
    """The events of the run that computed it, all answered by it."""


def _response_text(content: Any) -> str:
    if content is None:
        return ""
    if isinstance(content, BaseModel):
        return content.model_dump_json()
    if isinstance(content, (dict, list)):
        return json.dumps(content, ensure_ascii=False)
    return str(content)


def _run_error(response: Any) -> str | None:
    """Why a finished run failed, or None if it did not.

    Agno reports a workflow whose last step failed as completed, with that step's error as the
    run's content, so the last step's result decides; an earlier step that failed and was skipped
    does not.
    """
    if getattr(response, "status", None) == "ERROR":
        return str(response.content)
    step_results = getattr(response, "step_results", None) or []
    last = step_results[-1] if step_results else []
    for step in last if isinstance(last, list) else [last]:
        if getattr(step, "success", True) is False:
            return str(getattr(step, "error", None))
    return None


def _inbound(messages: list[PhotonMessage], attachment_ids: list[str], reach: Reach) -> dict[str, Any]:
    """What the model needs to know about the messages it is answering (one sender, one space), and
    what its Photon tools may act on."""
    latest = messages[-1]
    inbound: dict[str, Any] = {
        "space_id": latest.space_id,
        "message_id": latest.id,
        "platform": latest.platform,
        "sender_id": latest.sender_id,
        "reach": reach,
    }
    if len(messages) > 1:
        inbound["message_ids"] = [message.id for message in messages]
    if attachment_ids:
        inbound["attachment_ids"] = attachment_ids
    return inbound


class PhotonResponder:
    """Answer inbound messages with an agent, team, or workflow.

    Pass ``handle_batch`` to ``PhotonEventStream.listen_batches`` (recommended: a caption and its
    photo are answered together), or ``handle`` to ``PhotonEventStream.listen`` or a webhook route.
    Inbound text, attachment, and group messages are answered; other events are skipped.

    Each run gets ``user_id`` = sender, ``session_id`` = space, and the inbound ids as the
    ``photon`` dependency, which is added to the run's context so the model can reply with
    ``PhotonTools``. If no tool call in the run replied to that space, the run's final content is
    sent back. When Photon does not accept that reply for a transient reason, the event is retried
    by sending the same reply again; the entity does not run twice. Duplicate deliveries of an
    answered event are skipped.
    """

    def __init__(
        self,
        entity: Entity,
        client: PhotonClient | None = None,
        *,
        error_message: str | None = DEFAULT_ERROR_MESSAGE,
        typing_indicator: bool = False,
        read_receipts: bool = False,
        reach: Reach = "conversation",
    ) -> None:
        """Create a responder.

        Args:
            entity: What answers.
            client: The project connection. Defaults to one built from the environment.
            error_message: Sent when a run fails. ``None`` sends nothing.
            typing_indicator: Show a typing indicator during the run. Off by default: each indicator
                is stored as a message in the space, and a shared iMessage line can reject it.
            read_receipts: Before the run starts, send a read receipt for the latest message being
                answered. On iMessage this marks the whole conversation read; elsewhere it reads that
                message. Off by default, like ``typing_indicator``; a platform without read receipts
                (Telegram) refuses it, and the reply still goes out.
            reach: What ``PhotonTools`` may act on during a run. ``"conversation"`` (default) limits
                them to the conversation being answered, so whoever writes to the line cannot make the
                agent read other conversations, find users, or message anyone else. ``"project"`` lets
                them act on the whole project; use it only when everyone who can message the line is
                trusted.
        """
        if reach not in get_args(Reach):
            raise ValueError(f"reach must be one of {get_args(Reach)}, not {reach!r}")
        self.entity = entity
        self.client = client or PhotonClient()
        self.error_message = error_message
        self.typing_indicator = typing_indicator
        self.read_receipts = read_receipts
        self.reach = reach
        self._recent: OrderedDict[str, None] = OrderedDict()
        self._in_flight: set[str] = set()
        self._unsent: OrderedDict[str, _Reply] = OrderedDict()

    def _remember(self, event_id: str) -> None:
        self._recent[event_id] = None
        if len(self._recent) > _RECENT_EVENTS:
            self._recent.popitem(last=False)

    async def handle(self, event: PhotonEvent) -> Disposition:
        """Answer one event. Pass to ``PhotonEventStream.listen`` or call from a webhook route."""
        return (await self.handle_batch([event]))[event.id]

    async def handle_batch(self, events: list[PhotonEvent]) -> dict[str, Disposition]:
        """Answer a batch of events. Pass to ``PhotonEventStream.listen_batches``.

        Consecutive messages from the same sender in the same space become one run, so a photo
        sent with a caption (two messages on iMessage) is answered once, with both. In a group
        space, another person's message in between starts a new run, keeping turns in order.
        """
        groups: list[tuple[list[PhotonEvent], _Reply | None]] = []
        open_group: dict[str, list[PhotonEvent]] = {}  # space id -> its latest group
        resends: dict[str, list[PhotonEvent]] = {}  # a waiting reply's last event id -> its events here
        results: dict[str, Disposition] = {}
        for event in events:
            if event.id in results:
                continue
            results[event.id] = Disposition.SKIPPED
            message = event.message
            if event.type != "message.received" or message is None or message.content_type not in _ANSWERED_CONTENT:
                continue
            if not message.agent_user_id or message.sender_id == message.agent_user_id:
                continue
            if event.id in self._recent:
                results[event.id] = Disposition.HANDLED
                continue
            if event.id in self._in_flight:
                results[event.id] = Disposition.RETRY
                continue
            unsent = self._unsent.get(event.id)
            if unsent is not None:
                open_group.pop(message.space_id, None)
                if unsent.target.event_id not in resends:
                    resends[unsent.target.event_id] = []
                    groups.append((resends[unsent.target.event_id], unsent))
                resends[unsent.target.event_id].append(event)
                continue
            group = open_group.get(message.space_id)
            if group is None or group[-1].message.sender_id != message.sender_id:  # type: ignore[union-attr]
                group = open_group[message.space_id] = []
                groups.append((group, None))
            group.append(event)
        plan = [
            (group, unsent, unsent.event_ids if unsent is not None else tuple(event.id for event in group))
            for group, unsent in groups
        ]
        for _, _, ids in plan:
            self._in_flight.update(ids)
        try:
            while plan:
                group, unsent, ids = plan.pop(0)
                try:
                    outcome = await (self._answer(group) if unsent is None else self._resend(unsent))
                except Exception as error:
                    logger.error("Photon: could not handle events %s: %s", sorted(ids), error)
                    outcome = Disposition.SKIPPED
                finally:
                    self._in_flight.difference_update(ids)
                for event in group:
                    results[event.id] = outcome
                if outcome is not Disposition.RETRY:
                    for event_id in ids:
                        self._remember(event_id)
        finally:
            for _, _, ids in plan:
                self._in_flight.difference_update(ids)
        return results

    async def _answer(self, events: list[PhotonEvent]) -> Disposition:
        from agno.agent import RemoteAgent
        from agno.team import RemoteTeam

        event = events[-1]
        event_ids = tuple(e.id for e in events)
        messages = [e.message for e in events if e.message is not None]
        message = messages[-1]
        assert message.agent_user_id is not None
        target = ReplyTarget(event.id, message.space_id, message.agent_user_id)
        await self._mark_read(target, message)
        await self._typing(target, True)
        try:
            attachment_ids = [attachment for message in messages for attachment in message.attachment_ids()]
            images, notes = await prepare_media(self.client._api, attachment_ids)
            text = "\n".join(filter(None, (message.text() for message in messages)))
            text = "\n".join([text or "(The user sent attachments without text.)", *notes])
            # Remote entities run in another process, where this process's tool calls cannot reply.
            scope: AbstractContextManager[ReplyScope | None] = (
                nullcontext()
                if isinstance(self.entity, (RemoteAgent, RemoteTeam))
                else reply_scope(target, self.client.project_id, self.reach, attachment_ids)
            )
            with scope as reply:
                response = await self.entity.arun(
                    text,
                    user_id=message.sender_id,
                    session_id=message.space_id,
                    # The model sees ids only through its context: PhotonTools needs space_id to reply.
                    dependencies={"photon": _inbound(messages, attachment_ids, self.reach)},
                    add_dependencies_to_context=True,
                    images=images or None,
                )
        except Exception as error:
            logger.error("Photon: run failed for event %s: %s", event.id, error)
            return await self._reply(target, self.error_message, event_key(event.id, "error"), event_ids)
        finally:
            await self._typing(target, False)

        if getattr(response, "is_paused", False):
            logger.warning("Photon: run for event %s is paused for confirmation; not replying automatically.", event.id)
            return Disposition.SKIPPED
        if reply is not None and reply.replied:
            return Disposition.HANDLED
        if getattr(response, "status", None) == "CANCELLED":
            # The content is the cancellation reason, written for the operator, not the person.
            logger.warning("Photon: run for event %s was cancelled; not replying.", event.id)
            return Disposition.SKIPPED
        failure = _run_error(response)
        if failure is not None:
            logger.error("Photon: run for event %s failed: %s", event.id, failure)
            return await self._reply(target, self.error_message, event_key(event.id, "error"), event_ids)
        return await self._reply(target, _response_text(response.content), event_key(event.id, "reply"), event_ids)

    async def _reply(self, target: ReplyTarget, text: str | None, key: str, event_ids: tuple[str, ...]) -> Disposition:
        if not text:
            return Disposition.HANDLED
        return await self._send(_Reply(target, text, key, event_ids))

    async def _resend(self, reply: _Reply) -> Disposition:
        """Send a waiting reply again, as the answer to all the events of its run."""
        self._withdraw(reply)
        return await self._send(reply)

    def _withdraw(self, reply: _Reply) -> None:
        for event_id in reply.event_ids:
            if self._unsent.get(event_id) is reply:
                del self._unsent[event_id]

    async def _send(self, reply: _Reply) -> Disposition:
        """Send a computed reply. On a transient failure, keep it so the retry sends it again."""
        api = self.client._api
        target = reply.target
        try:
            await api.arun(
                api.send(
                    target.space_id,
                    MessageContent.prepare(reply.text),
                    sender_id=target.agent_user_id,
                    idempotency_key=reply.idempotency_key,
                )
            )
        except PhotonToolError as error:
            logger.error("Photon: reply in %s failed: %s %s", target.space_id, error.code, error.message)
            if is_retryable(error):
                for event_id in reply.event_ids:
                    self._unsent[event_id] = reply
                while len(self._unsent) > _RECENT_EVENTS:
                    oldest = next(iter(self._unsent.values()))
                    if oldest is reply:
                        break
                    self._withdraw(oldest)
                return Disposition.RETRY
            return Disposition.SKIPPED
        logger.info("Photon: replied in %s", target.space_id)
        return Disposition.HANDLED

    async def _mark_read(self, target: ReplyTarget, message: PhotonMessage) -> None:
        if not self.read_receipts:
            return
        api = self.client._api
        key = event_key(target.event_id, "read")
        # A read receipt is best effort, like typing.
        try:
            await api.arun(api.mark_read(target.space_id, message.platform, target.agent_user_id, message.id, key))
        except PhotonToolError as error:
            logger.debug("Photon: no read receipt in %s: %s", target.space_id, error.code)

    async def _typing(self, target: ReplyTarget, is_typing: bool) -> None:
        if not self.typing_indicator:
            return
        api = self.client._api
        # A typing indicator is best effort; some platforms do not support it.
        with suppress(PhotonToolError):
            await api.arun(api.set_typing(target.space_id, target.agent_user_id, is_typing))
