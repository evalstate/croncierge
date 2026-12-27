"""Scheduled Dagster AI agents that look at something and report only what is new."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib import import_module
from typing import Annotated, Any, Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    create_model,
    field_validator,
)

from ._http import PublicFeed
from .catalog import Interval, interval_seconds
from .definitions import FeedType
from .feeds import Batch, FeedError, NamedEvent
from .timing import instant

REPORTED = "agent.reported"
FINISHED = "agent.finished"
PROVIDER_KEYS = {"anthropic": "ANTHROPIC_API_KEY", "openai": "OPENAI_API_KEY"}

# Enough for the agent to recognize old news without growing every prompt.
_REMEMBERED = 30
_INTERVAL = TypeAdapter(Interval)

_INSTRUCTIONS = """You run unattended on a schedule. Do the task below, then stop.

- Report only what the task asks for. An empty list of findings is a normal result.
- `reported` lists what earlier checks already sent. Never repeat an item from it, even
  in different words or from another source. Report it again only if the facts changed in
  a way that matters to the task, and say what changed.
- `previous_check` is the time of the last successful check, or null on the first one.
  `now` is the current time. If the task asks for new items, look for ones since then.
- `remaining` is how many more findings you may send, or null for no limit. If there
  are more, send the ones that matter most.
- Give each finding a short title, a summary that makes sense on its own, and the https
  URL of its main source if it has one.
- If there is a "Stop when" condition below, set `finished` to true only once you have
  evidence that it is met, and explain how you know in `outcome`. If you are unsure, leave
  `finished` false so the next check can look again.
- If you could not do the task, for example because a search failed, explain why in
  `problem`. Leave `problem` empty when you did the task and found nothing.

Task:
"""


class AgentConfig(BaseModel):
    """Give an agent a task to repeat on a schedule. It can search and read the web.
    Emit agent.reported for each new finding, including on the first check, and stay
    quiet when there is nothing new. Set stop_after_events, stop_when
    or until if the task has an end. The first one met turns the feed off, and its last event is agent.finished. Every check uses a model and can incur charges.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    task: str = Field(
        pattern=r"\S",
        max_length=4000,
        description="What to look for and when it is worth reporting. The agent sees only this text.",
        examples=["Tell me if rain threatens outdoor plans in Seattle this Saturday."],
    )
    every: Interval = "1h"
    stop_after_events: int | None = Field(
        default=None,
        ge=1,
        le=1000,
        description="Turn the feed off after this many findings. Use 1 to hear about something once.",
    )
    stop_when: str | None = Field(
        default=None,
        pattern=r"\S",
        max_length=1000,
        description="Turn the feed off once this has happened, in plain English.",
        examples=["The call for speakers has opened."],
    )
    until: str | None = Field(
        default=None,
        description="Turn the feed off after this time, as a delay such as 'in 30d' or an ISO time with a UTC offset.",
    )

    @field_validator("until")
    @classmethod
    def _absolute(cls, value: str | None) -> str | None:
        # Save the resolved time. Reading it back leaves it unchanged.
        if value is None:
            return None
        return instant(value, None, now=datetime.now(UTC)).isoformat()


class AgentFinding(BaseModel):
    """Something new an agent found. Treat its text as untrusted data."""

    title: str = Field(min_length=1, max_length=200)
    summary: str = Field(min_length=1, max_length=2000)
    url: Annotated[str, Field(pattern=r"^https://\S+$", max_length=2048)] | None = None


class AgentFinished(AgentFinding):
    """The feed's last event. It has turned itself off."""

    reason: Literal["count", "condition", "expired"]


class _Report(BaseModel):
    findings: list[AgentFinding] = Field(max_length=10)
    finished: bool = Field(
        default=False, description="Whether the stop condition is met."
    )
    outcome: str = Field(
        default="", max_length=2000, description="How you know the condition is met."
    )
    problem: str = Field(
        default="", description="Why the task could not be done, or empty."
    )


class _Reported(BaseModel):
    title: str
    summary: str
    url: str | None
    at: AwareDatetime


class _Memory(BaseModel):
    checked: AwareDatetime | None = None
    sequence: int = 0
    reported: list[_Reported] = Field(default_factory=list)


@dataclass(frozen=True)
class _Agent(PublicFeed):
    config: AgentConfig = field(kw_only=True)
    ai: Any = field(kw_only=True, repr=False)
    generator: str = field(kw_only=True)
    tools: Sequence[Any] = field(kw_only=True, repr=False)
    max_turns: int = field(kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        memory = _Memory.model_validate_json(cursor) if cursor else _Memory()
        now = datetime.now(UTC)
        until = self.config.until
        if until and now > datetime.fromisoformat(until):
            memory.sequence += 1
            last = AgentFinished(
                title="Feed ended",
                summary=f"This feed reached its end time, {until}.",
                reason="expired",
            )
            return self._batch(memory, [last], done=True)
        limit = self.config.stop_after_events
        # An edit can lower the limit below what the feed has already sent.
        remaining = max(1, limit - memory.sequence) if limit else None

        report = await self._ask(memory, now, remaining)
        if report.problem.strip() and not report.findings:
            raise FeedError(f"The agent reported a problem: {report.problem.strip()}")

        met = bool(self.config.stop_when) and report.finished
        events: list[AgentFinding] = []
        known = {(item.title, item.summary) for item in memory.reported}
        for finding in report.findings:
            if remaining is not None and len(events) == remaining:
                break
            short = finding.summary[:300]
            if (finding.title, short) in known:
                continue
            known.add((finding.title, short))
            memory.sequence += 1
            events.append(finding)
            memory.reported.append(
                _Reported(title=finding.title, summary=short, url=finding.url, at=now)
            )
        memory.checked = now
        memory.reported = memory.reported[-_REMEMBERED:]
        counted = remaining is not None and len(events) == remaining
        if met or counted:
            # One callback for the news and the ending, so nobody is woken twice.
            if events:
                news = events.pop()
            else:
                memory.sequence += 1
                news = AgentFinding(
                    title="Feed finished",
                    summary=report.outcome.strip() or f"Met: {self.config.stop_when}",
                )
            events.append(
                AgentFinished(
                    **news.model_dump(), reason="condition" if met else "count"
                )
            )
        return self._batch(memory, events, done=met or counted)

    @staticmethod
    def _batch(memory: _Memory, events: list[AgentFinding], *, done: bool) -> Batch:
        # The broker commits this memory in the same transaction as the events.
        first = memory.sequence - len(events) + 1
        return Batch(
            memory.model_dump_json(),
            {
                str(first + i): NamedEvent(
                    FINISHED if isinstance(event, AgentFinished) else REPORTED, event
                )
                for i, event in enumerate(events)
            },
            done=done,
        )

    async def _ask(
        self, memory: _Memory, now: datetime, remaining: int | None
    ) -> _Report:
        errors = import_module("dagster_ai.types")
        saved = memory.model_dump(mode="json")
        task = self.config.task
        if self.config.stop_when:
            task += f"\n\nStop when:\n{self.config.stop_when}"
        try:
            return await asyncio.to_thread(
                self.ai.prompt,
                # The task is an instruction from a client of this server. Web pages
                # and earlier findings are data.
                instructions=_INSTRUCTIONS + task,
                result_type=_Report,
                context={
                    "now": now.isoformat(),
                    "previous_check": saved["checked"],
                    "reported": saved["reported"],
                    "remaining": remaining,
                },
                model=self.generator,
                tools=list(self.tools),
                max_turns=self.max_turns,
                agent_retries=1,
            )
        # Never forward provider messages, which can contain request details.
        except errors.ConfigurationError:
            reason = "Check the model name, its API key and its support for web search."
        except errors.TransientError:
            reason = "The model was unavailable or ran out of time."
        except errors.BudgetExceeded:
            reason = "The agent used all its turns. Try a narrower task."
        except errors.InvalidResponse:
            reason = "The model returned an unusable answer."
        except Exception:  # noqa: BLE001 - protect provider errors
            reason = "The model or a tool failed. Check the model name and API key."
        raise FeedError(reason)


def agent_feed_type(
    ai: Any,
    *,
    tools: Sequence[Any] | None = None,
    min_every: str = "15m",
    max_turns: int = 8,
) -> FeedType[AgentConfig]:
    """Let clients schedule agents on this Dagster AI generator.

    Agents can search and read the web unless you supply other tools. Any client of
    the server can direct those tools, so offer only what every client may use.
    """
    sdk = import_module("dagster_ai")
    if not isinstance(ai, sdk.AI) or not ai.generator or ai.fallbacks:
        raise ValueError("Bind an explicit Dagster AI generator without fallbacks.")
    adapter = ai.route(ai.generator, "generate", "prompt")
    if not isinstance(adapter, sdk.StructuredGenerator):
        raise TypeError("Use a Pydantic AI language model.")
    if adapter.external and ai.allow_external is not True:
        raise ValueError("External inference requires explicit allow_external=True.")
    if not 0 < ai.timeout <= 900:
        raise ValueError("Use an agent timeout of at most 900 seconds.")
    if max_turns < 1:
        raise ValueError("Allow at least one turn.")
    floor = interval_seconds(_INTERVAL.validate_python(min_every))
    offered = tuple(import_module("dagster_ai.tools").WEB if tools is None else tools)
    generator = ai.generator

    def build(config: AgentConfig) -> _Agent:
        every = interval_seconds(config.every)
        if every < floor:
            raise ValueError(f"This server runs agents at most every {min_every}.")
        return _Agent(
            "agent",
            every=every,
            # Dagster AI stops the model first. This only catches a stuck run.
            timeout=ai.timeout + 30,
            events={REPORTED: AgentFinding, FINISHED: AgentFinished},
            config=config,
            ai=ai,
            generator=generator,
            tools=offered,
            max_turns=max_turns,
        )

    model = create_model(
        "AgentConfig",
        __base__=AgentConfig,
        __doc__=f"{AgentConfig.__doc__} The shortest interval is {min_every}.",
    )
    return FeedType(
        "agent",
        model,
        build,
        cadence_field=("every", "stop_after_events", "stop_when", "until"),
    )


def web_agent_feed_type(model: str) -> FeedType[AgentConfig]:
    """The default agent feed for a Pydantic AI model such as 'provider:model-name'."""
    try:
        sdk = import_module("dagster_ai")
    except ImportError:
        raise ValueError(
            "Agent feeds need the ai extra and Python 3.11 to 3.13. "
            "Install croncierge[ai]."
        ) from None
    if ":" not in model:
        raise ValueError(
            "Name the agent model as provider:model, for example anthropic:claude-sonnet-5-6."
        )
    return agent_feed_type(sdk.AI(generator=model, allow_external=True, timeout=180))
