"""The plugins that come with Croncierge."""

from collections.abc import Callable

from .activity import Activity
from .clocks import Clocks
from .message_board import Messages
from .monitor_plugins import AgentMonitors, DecisionMonitors
from .pings import Pings
from .plugins import Plugin
from .task_board import Tasks


def default_plugins() -> dict[str, Callable[[], Plugin]]:
    """What a server offers unless the operator says otherwise, by name."""
    return {
        "activity": Activity,
        "agent-monitors": AgentMonitors,
        "clocks": Clocks,
        "decision-monitors": DecisionMonitors,
        "messages": Messages,
        "pings": Pings,
        "tasks": Tasks,
    }
